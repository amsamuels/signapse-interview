package server

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"hlsorchestrator/internal/metrics"
	"hlsorchestrator/internal/model"
	"hlsorchestrator/internal/store"
)

type Config struct {
	Addr string
}

type Dependencies struct {
	Log     *slog.Logger
	Store   store.Store
	Metrics *metrics.Counters
	Config  Config
}

// making server dependencies private as the server should be the only one to access them
type Server struct {
	routes  *http.ServeMux
	handler http.Handler
	log     *slog.Logger
	store   store.Store
	metrics *metrics.Counters

	httpServer *http.Server
}

func New(deps Dependencies) *Server {
	log := deps.Log
	if log == nil {
		log = slog.Default()
	}
	m := deps.Metrics
	if m == nil {
		m = &metrics.Counters{}
	}
	cfg := deps.Config
	if strings.TrimSpace(cfg.Addr) == "" {
		cfg.Addr = ":8080"
	}

	s := &Server{
		routes:  http.NewServeMux(),
		log:     log,
		store:   deps.Store,
		metrics: m,
	}
	s.registerRoutes()

	s.handler = requestLogger(s.log, s.routes)
	s.httpServer = &http.Server{
		Addr:    cfg.Addr,
		Handler: s.handler,
	}
	return s
}

func (s *Server) registerRoutes() {
	s.routes.HandleFunc("GET /healthz", s.handleHealthz)
	s.routes.HandleFunc("GET /metrics", s.handleMetrics)
	s.routes.HandleFunc("POST /streams/{stream_id}/renditions/{rendition}/segments", s.handleRegisterSegmentRoute)
	s.routes.HandleFunc("GET /streams/{stream_id}/renditions/{rendition}/playlist.m3u8", s.handlePlaylistRoute)
	s.routes.HandleFunc("POST /streams/{stream_id}/end", s.handleEndStreamRoute)
}

func (s *Server) Handler() http.Handler {
	return s.handler
}

func (s *Server) HTTPServer() *http.Server {
	return s.httpServer
}

func (s *Server) ListenAndServe() error {
	return s.httpServer.ListenAndServe()
}

func (s *Server) Shutdown(ctx context.Context) error {
	return ShutdownHTTPServer(ctx, s.log, s.httpServer)
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("content-type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok\n"))
}

func (s *Server) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("content-type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = w.Write([]byte(s.metrics.PrometheusText()))
}

func (s *Server) handleRegisterSegmentRoute(w http.ResponseWriter, r *http.Request) {
	s.handleRegisterSegment(w, r, r.PathValue("stream_id"), r.PathValue("rendition"))
}

func (s *Server) handlePlaylistRoute(w http.ResponseWriter, r *http.Request) {
	s.handlePlaylist(w, r.PathValue("stream_id"), r.PathValue("rendition"))
}

func (s *Server) handleEndStreamRoute(w http.ResponseWriter, r *http.Request) {
	s.handleEndStream(w, r.PathValue("stream_id"))
}

func (s *Server) handleRegisterSegment(w http.ResponseWriter, r *http.Request, streamID, rendition string) {
	var seg model.Segment
	if err := json.NewDecoder(r.Body).Decode(&seg); err != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}
	if seg.Sequence < 0 || seg.Duration <= 0 || strings.TrimSpace(seg.Path) == "" {
		http.Error(w, "invalid segment fields", http.StatusBadRequest)
		return
	}

	res, err := s.store.RegisterSegment(streamID, rendition, seg)
	switch res {
	case store.RegisterRejectedEnded:
		s.metrics.SegmentsRejected.Add(1)
		http.Error(w, "stream ended", http.StatusGone)
	case store.RegisterConflict:
		s.metrics.Conflicts.Add(1)
		http.Error(w, "conflicting duplicate sequence", http.StatusConflict)
	case store.RegisterDuplicate:
		s.metrics.Duplicates.Add(1)
		w.WriteHeader(http.StatusOK)
	case store.RegisterOK:
		s.metrics.SegmentsRegistered.Add(1)
		w.WriteHeader(http.StatusCreated)
	default:
		if err != nil {
			s.log.Error("register segment error", "err", err, "stream_id", streamID, "rendition", rendition, "sequence", seg.Sequence)
		}
		http.Error(w, "internal error", http.StatusInternalServerError)
	}
}

func (s *Server) handlePlaylist(w http.ResponseWriter, streamID, rendition string) {
	pl, err := s.store.GetPlaylist(streamID, rendition)
	if err != nil {
		s.log.Error("get playlist error", "err", err, "stream_id", streamID, "rendition", rendition)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	s.metrics.PlaylistsServed.Add(1)
	w.Header().Set("content-type", "application/vnd.apple.mpegurl; charset=utf-8")
	w.Header().Set("cache-control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(pl.Playlist))
}

func (s *Server) handleEndStream(w http.ResponseWriter, streamID string) {
	changed, err := s.store.EndStream(streamID)
	if err != nil {
		s.log.Error("end stream error", "err", err, "stream_id", streamID)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	if changed {
		s.metrics.StreamsEnded.Add(1)
	}
	w.WriteHeader(http.StatusOK)
}

func requestLogger(log *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rr := &respRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rr, r)
		log.Info("http request",
			"method", r.Method,
			"path", r.URL.Path,
			"status", rr.status,
			"duration_ms", time.Since(start).Milliseconds(),
		)
	})
}

type respRecorder struct {
	http.ResponseWriter
	status int
}

func (r *respRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func ShutdownHTTPServer(ctx context.Context, log *slog.Logger, srv *http.Server) error {
	err := srv.Shutdown(ctx)
	if err != nil && !errors.Is(err, context.Canceled) {
		log.Error("http server shutdown error", "err", err)
	}
	return err
}