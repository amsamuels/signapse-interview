package store

import (
	"errors"
	"math"
	"strings"
	"sync"

	"hlsorchestrator/internal/model"
)

var (
	// Returned when new segments are registered after a stream has ended.
	ErrStreamEnded = errors.New("stream has ended")

	// Returned when a duplicate sequence arrives with different metadata.
	ErrConflictingDuplicate = errors.New("conflicting duplicate segment")
)

/*
Store defines the persistence + orchestration contract.

We keep it abstract so we can swap:
- In-memory store (this implementation)
- Redis / DB / distributed store (future)
*/
type Store interface {
	RegisterSegment(streamID, rendition string, seg model.Segment) (RegisterResult, error)
	GetPlaylist(streamID, rendition string) (PlaylistResult, error)
	EndStream(streamID string) (bool, error)
}

/*
RegisterResult communicates how a segment registration was handled.

We return this instead of relying purely on errors so the HTTP layer
can map results → status codes cleanly.
*/
type RegisterResult int

const (
	RegisterOK RegisterResult = iota // New segment accepted
	RegisterDuplicate                // Idempotent duplicate
	RegisterRejectedEnded            // Stream already ended
	RegisterConflict                 // Duplicate with conflicting metadata
)

/*
PlaylistResult is returned when building an HLS playlist.

Playlist → the rendered m3u8 text
Ended    → whether #EXT-X-ENDLIST should be present
Found    → whether stream/rendition existed
*/
type PlaylistResult struct {
	Playlist string
	Ended    bool
	Found    bool
}

/*
InMemoryStore is the root state container.

Hierarchy:
Store
 └── Streams
      └── Renditions
           └── Segments

We use RWMutex for safe concurrent reads/writes.
*/
type InMemoryStore struct {
	mu         sync.RWMutex              // Guards streams map
	streams    map[string]*streamState  // stream_id → state
	windowSize int                      // Default sliding window size
}

/*
streamState represents a single live stream.

A stream:
- Can have multiple renditions (720p, 480p, etc.)
- Can be ended (no more segments accepted)
*/
type streamState struct {
	mu         sync.RWMutex
	ended      bool                              // Whether stream is finalized
	renditions map[string]*renditionState        // rendition → state
}

/*
renditionState tracks segment continuity + windowing
for a specific rendition of a stream.

Key responsibility:
Maintain the highest contiguous sequence so we never
expose gaps in playlists.
*/
type renditionState struct {
	mu sync.RWMutex

	segments map[int64]model.Segment
	// All known segments by sequence number.
	// May contain out-of-order arrivals.

	nextExpected int64
	// Next sequence we are waiting for to extend
	// the contiguous publishable range.

	highestContig int64
	// Highest sequence number that is fully contiguous
	// from 0..N with no gaps.

	hasContiguous bool
	// Whether we have established any contiguous range yet.

	windowSize int
	// Sliding window size for live playlist generation.
}

func New(windowSize int) *InMemoryStore {
	if windowSize <= 0 {
		windowSize = 6
	}
	return &InMemoryStore{
		streams:    make(map[string]*streamState),
		windowSize: windowSize,
	}
}

// NewInMemory is the public constructor used by HTTP/server layers.
func NewInMemory(windowSize int) *InMemoryStore {
	return New(windowSize)
}

func (s *InMemoryStore) getOrCreateStream(streamID string) *streamState {
	s.mu.Lock()
	defer s.mu.Unlock()

	st, ok := s.streams[streamID]
	if !ok {
		// Initialize stream container on first touch.
		st = &streamState{
			renditions: make(map[string]*renditionState),
		}
		s.streams[streamID] = st
	}
	return st
}

func (st *streamState) getOrCreateRendition(name string, window int) *renditionState {
	st.mu.Lock()
	defer st.mu.Unlock()

	r, ok := st.renditions[name]
	if !ok {
		// Each rendition maintains its own segment continuity.
		r = &renditionState{
			segments:      make(map[int64]model.Segment),
			nextExpected:  0,
			highestContig: -1,
			windowSize:    window,
		}
		st.renditions[name] = r
	}
	return r
}

func (s *InMemoryStore) EndStream(streamID string) (bool, error) {
	st := s.getOrCreateStream(streamID)

	st.mu.Lock()
	defer st.mu.Unlock()

	if st.ended {
		return false, nil
	}

	st.ended = true
	return true, nil
}

func (s *InMemoryStore) RegisterSegment(streamID, rendition string, seg model.Segment) (RegisterResult, error) {
	st := s.getOrCreateStream(streamID)

	// Lock stream state while checking ended and resolving rendition.
	// This makes RegisterSegment vs EndStream linearizable.
	st.mu.Lock()
	if st.ended {
		st.mu.Unlock()
		return RegisterRejectedEnded, ErrStreamEnded
	}

	r, ok := st.renditions[rendition]
	if !ok {
		r = &renditionState{
			segments:      make(map[int64]model.Segment),
			nextExpected:  0,
			highestContig: -1,
			windowSize:    s.windowSize,
		}
		st.renditions[rendition] = r
	}

	// Keep stream lock until rendition lock is acquired to prevent end/register races.
	r.mu.Lock()
	st.mu.Unlock()
	defer r.mu.Unlock()

	// Dedup handling.
	if existing, ok := r.segments[seg.Sequence]; ok {
		if existing.Path == seg.Path && existing.Duration == seg.Duration {
			return RegisterDuplicate, nil
		}
		return RegisterConflict, ErrConflictingDuplicate
	}

	// Anchor continuity to the first sequence we ever see for this rendition.
	// Live ingest often starts at non-zero sequence numbers.
	if !r.hasContiguous && len(r.segments) == 0 {
		r.nextExpected = seg.Sequence
	}

	r.segments[seg.Sequence] = seg

	// Advance contiguous publishable range.
	for {
		_, ok := r.segments[r.nextExpected]
		if !ok {
			break
		}
		r.hasContiguous = true
		r.highestContig = r.nextExpected
		r.nextExpected++
	}

	// Opportunistic cleanup: retain buffer behind live edge.
	if r.hasContiguous {
		minKeep := r.highestContig - int64(r.windowSize*3)
		if minKeep < 0 {
			minKeep = 0
		}
		for seq := range r.segments {
			if seq < minKeep {
				delete(r.segments, seq)
			}
		}
	}

	return RegisterOK, nil
}

func (s *InMemoryStore) GetPlaylist(streamID, rendition string) (PlaylistResult, error) {
	s.mu.RLock()
	st, ok := s.streams[streamID]
	s.mu.RUnlock()
	if !ok {
		return PlaylistResult{
			Playlist: renderPlaylist(nil, 0, false),
			Ended:    false,
			Found:    false,
		}, nil
	}

	st.mu.RLock()
	ended := st.ended
	r, ok := st.renditions[rendition]
	if !ok {
		st.mu.RUnlock()
		return PlaylistResult{
			Playlist: renderPlaylist(nil, 0, ended),
			Ended:    ended,
			Found:    false,
		}, nil
	}
	r.mu.RLock()
	st.mu.RUnlock()
	defer r.mu.RUnlock()

	mediaSequence := int64(0)
	segments := make([]model.Segment, 0, r.windowSize)

	if r.hasContiguous {
		startSeq := r.highestContig
		for startSeq > 0 && (r.highestContig-startSeq+1) < int64(r.windowSize) {
			if _, exists := r.segments[startSeq-1]; !exists {
				break
			}
			startSeq--
		}
		mediaSequence = startSeq

		for seq := startSeq; seq <= r.highestContig; seq++ {
			seg, exists := r.segments[seq]
			if !exists {
				// Never expose gaps. Truncate at first missing sequence.
				break
			}
			segments = append(segments, seg)
		}
	}

	return PlaylistResult{
		Playlist: renderPlaylist(segments, mediaSequence, ended),
		Ended:    ended,
		Found:    true,
	}, nil
}

func renderPlaylist(segments []model.Segment, mediaSequence int64, ended bool) string {
	targetDuration := 1
	for _, seg := range segments {
		d := int(math.Ceil(seg.Duration))
		if d > targetDuration {
			targetDuration = d
		}
	}

	var b strings.Builder
	b.WriteString("#EXTM3U\n")
	b.WriteString("#EXT-X-VERSION:3\n")
	b.WriteString("#EXT-X-TARGETDURATION:")
	b.WriteString(ftoaStrconv(float64(targetDuration)))
	b.WriteString("\n")
	b.WriteString("#EXT-X-MEDIA-SEQUENCE:")
	b.WriteString(ftoaStrconv(float64(mediaSequence)))
	b.WriteString("\n\n")

	for _, seg := range segments {
		b.WriteString("#EXTINF:")
		b.WriteString(ftoaStrconv(seg.Duration))
		b.WriteString(",\n")
		b.WriteString(seg.Path)
		b.WriteString("\n")
	}

	if ended {
		b.WriteString("#EXT-X-ENDLIST\n")
	}

	return b.String()
}