package store

import (
	"fmt"
	"strings"
	"sync"
	"testing"

	"hlsorchestrator/internal/model"
)

func TestPlaylistGeneration_TableDriven(t *testing.T) {
	tests := []struct {
		name             string
		windowSize       int
		segments         []model.Segment
		wantContains     []string
		wantNotContains  []string
	}{
		{
			name: "out of order does not expose gaps then becomes contiguous",
			windowSize: 6,
			segments: []model.Segment{
				{Sequence: 0, Duration: 2.0, Path: "/segments/0.ts"},
				{Sequence: 2, Duration: 2.0, Path: "/segments/2.ts"},
				{Sequence: 1, Duration: 2.0, Path: "/segments/1.ts"},
			},
			wantContains: []string{
				"#EXT-X-MEDIA-SEQUENCE:0",
				"/segments/0.ts",
				"/segments/1.ts",
				"/segments/2.ts",
			},
		},
		{
			name: "non zero starting sequence is published",
			windowSize: 6,
			segments: []model.Segment{
				{Sequence: 42, Duration: 2.0, Path: "/segments/42.ts"},
			},
			wantContains: []string{
				"#EXT-X-MEDIA-SEQUENCE:42",
				"/segments/42.ts",
			},
		},
		{
			name: "target duration uses ceil of max segment duration",
			windowSize: 2,
			segments: []model.Segment{
				{Sequence: 10, Duration: 1.2, Path: "/segments/10.ts"},
				{Sequence: 11, Duration: 2.01, Path: "/segments/11.ts"},
			},
			wantContains: []string{
				"#EXT-X-TARGETDURATION:3",
				"#EXT-X-MEDIA-SEQUENCE:10",
			},
		},
		{
			name: "sliding window keeps latest contiguous segments",
			windowSize: 2,
			segments: []model.Segment{
				{Sequence: 10, Duration: 2.0, Path: "/segments/10.ts"},
				{Sequence: 11, Duration: 2.0, Path: "/segments/11.ts"},
				{Sequence: 12, Duration: 2.0, Path: "/segments/12.ts"},
			},
			wantContains: []string{
				"#EXT-X-MEDIA-SEQUENCE:11",
				"/segments/11.ts",
				"/segments/12.ts",
			},
			wantNotContains: []string{
				"/segments/10.ts",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			st := NewInMemory(tt.windowSize)
			for _, seg := range tt.segments {
				if _, err := st.RegisterSegment("s1", "720p", seg); err != nil {
					t.Fatalf("register failed: %v", err)
				}
			}

			pl, _ := st.GetPlaylist("s1", "720p")
			for _, s := range tt.wantContains {
				if !strings.Contains(pl.Playlist, s) {
					t.Fatalf("expected %q in playlist:\n%s", s, pl.Playlist)
				}
			}
			for _, s := range tt.wantNotContains {
				if strings.Contains(pl.Playlist, s) {
					t.Fatalf("did not expect %q in playlist:\n%s", s, pl.Playlist)
				}
			}
		})
	}
}

func TestRegisterSegment_TableDriven(t *testing.T) {
	tests := []struct {
		name      string
		prepare   func(st *InMemoryStore)
		segment   model.Segment
		wantRes   RegisterResult
		wantErr   bool
	}{
		{
			name:    "new segment accepted",
			segment: model.Segment{Sequence: 0, Duration: 2.0, Path: "/segments/0.ts"},
			wantRes: RegisterOK,
		},
		{
			name: "duplicate segment is idempotent",
			prepare: func(st *InMemoryStore) {
				_, _ = st.RegisterSegment("s1", "720p", model.Segment{Sequence: 0, Duration: 2.0, Path: "/segments/0.ts"})
			},
			segment: model.Segment{Sequence: 0, Duration: 2.0, Path: "/segments/0.ts"},
			wantRes: RegisterDuplicate,
		},
		{
			name: "conflicting duplicate rejected",
			prepare: func(st *InMemoryStore) {
				_, _ = st.RegisterSegment("s1", "720p", model.Segment{Sequence: 0, Duration: 2.0, Path: "/segments/0.ts"})
			},
			segment: model.Segment{Sequence: 0, Duration: 3.0, Path: "/segments/0.ts"},
			wantRes: RegisterConflict,
			wantErr: true,
		},
		{
			name: "registration rejected after end stream",
			prepare: func(st *InMemoryStore) {
				_, _ = st.EndStream("s1")
			},
			segment: model.Segment{Sequence: 1, Duration: 2.0, Path: "/segments/1.ts"},
			wantRes: RegisterRejectedEnded,
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			st := NewInMemory(6)
			if tt.prepare != nil {
				tt.prepare(st)
			}
			gotRes, gotErr := st.RegisterSegment("s1", "720p", tt.segment)
			if gotRes != tt.wantRes {
				t.Fatalf("expected result %v got %v", tt.wantRes, gotRes)
			}
			if (gotErr != nil) != tt.wantErr {
				t.Fatalf("expected err=%v got err=%v", tt.wantErr, gotErr)
			}
		})
	}
}

func TestEndStreamAddsEndList(t *testing.T) {
	st := NewInMemory(6)
	_, _ = st.RegisterSegment("s1", "720p", model.Segment{Sequence: 0, Duration: 2.0, Path: "/segments/0.ts"})
	_, _ = st.EndStream("s1")

	pl, _ := st.GetPlaylist("s1", "720p")
	if !strings.Contains(pl.Playlist, "#EXT-X-ENDLIST") {
		t.Fatalf("expected endlist, got:\n%s", pl.Playlist)
	}
}

func TestConcurrentEndRejectsNewSegments(t *testing.T) {
	st := NewInMemory(6)

	const streamID = "s1"
	const rendition = "720p"

	var wg sync.WaitGroup
	endCh := make(chan struct{})

	workers := 8
	attemptsPerWorker := 200

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			<-endCh
			for i := 0; i < attemptsPerWorker; i++ {
				seq := int64(1000 + worker*attemptsPerWorker + i)
				_, _ = st.RegisterSegment(streamID, rendition, model.Segment{
					Sequence: seq,
					Duration: 2.0,
					Path:     fmt.Sprintf("/segments/%d.ts", seq),
				})
			}
		}(w)
	}

	_, _ = st.RegisterSegment(streamID, rendition, model.Segment{Sequence: 0, Duration: 2.0, Path: "/segments/0.ts"})
	_, _ = st.EndStream(streamID)
	close(endCh)
	wg.Wait()

	pl, _ := st.GetPlaylist(streamID, rendition)
	if !strings.Contains(pl.Playlist, "#EXT-X-ENDLIST") {
		t.Fatalf("expected endlist, got:\n%s", pl.Playlist)
	}
	if strings.Contains(pl.Playlist, "/segments/1000.ts") {
		t.Fatalf("found post-end segment in playlist, got:\n%s", pl.Playlist)
	}

	res, err := st.RegisterSegment(streamID, rendition, model.Segment{Sequence: 9_999_999, Duration: 2.0, Path: "/segments/9999999.ts"})
	if res != RegisterRejectedEnded || err == nil {
		t.Fatalf("expected rejected ended after concurrent end, got %v err=%v", res, err)
	}
}
