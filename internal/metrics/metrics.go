package metrics

import (
	"fmt"
	"sync/atomic"
)

type Counters struct {
	SegmentsRegistered atomic.Uint64
	Duplicates         atomic.Uint64
	Conflicts          atomic.Uint64
	SegmentsRejected   atomic.Uint64
	PlaylistsServed    atomic.Uint64
	StreamsEnded       atomic.Uint64
}

func (c *Counters) PrometheusText() string {
	// Minimal Prometheus exposition format (no external deps).
	return fmt.Sprintf(
		`# TYPE hls_segments_registered_total counter
hls_segments_registered_total %d
# TYPE hls_segment_duplicates_total counter
hls_segment_duplicates_total %d
# TYPE hls_segment_conflicts_total counter
hls_segment_conflicts_total %d
# TYPE hls_segments_rejected_total counter
hls_segments_rejected_total %d
# TYPE hls_playlists_served_total counter
hls_playlists_served_total %d
# TYPE hls_streams_ended_total counter
hls_streams_ended_total %d
`,
		c.SegmentsRegistered.Load(),
		c.Duplicates.Load(),
		c.Conflicts.Load(),
		c.SegmentsRejected.Load(),
		c.PlaylistsServed.Load(),
		c.StreamsEnded.Load(),
	)
}
