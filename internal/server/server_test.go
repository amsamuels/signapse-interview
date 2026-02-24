package server

import (
	"bytes"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"hlsorchestrator/internal/metrics"
	"hlsorchestrator/internal/model"
	"hlsorchestrator/internal/store"
)

func newTestServer(st *store.InMemoryStore) *Server {
	log := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{}))
	return New(Dependencies{
		Log:     log,
		Store:   st,
		Metrics: &metrics.Counters{},
		Config:  Config{Addr: ":0"},
	})
}

func TestRegisterSegment_TableDriven(t *testing.T) {
	tests := []struct {
		name         string
		prepare      func(st *store.InMemoryStore)
		body         string
		contentType  string
		wantStatus   int
		wantContains string
	}{
		{
			name:        "new segment returns created",
			body:        `{"sequence":0,"duration":2.0,"path":"/segments/0.ts"}`,
			contentType: "application/json",
			wantStatus:  http.StatusCreated,
		},
		{
			name: "duplicate segment returns ok",
			prepare: func(st *store.InMemoryStore) {
				_, _ = st.RegisterSegment("s1", "720p", model.Segment{Sequence: 0, Duration: 2.0, Path: "/segments/0.ts"})
			},
			body:        `{"sequence":0,"duration":2.0,"path":"/segments/0.ts"}`,
			contentType: "application/json",
			wantStatus:  http.StatusOK,
		},
		{
			name: "conflicting duplicate returns conflict",
			prepare: func(st *store.InMemoryStore) {
				_, _ = st.RegisterSegment("s1", "720p", model.Segment{Sequence: 0, Duration: 2.0, Path: "/segments/0.ts"})
			},
			body:         `{"sequence":0,"duration":3.0,"path":"/segments/0.ts"}`,
			contentType:  "application/json",
			wantStatus:   http.StatusConflict,
			wantContains: "conflicting duplicate sequence",
		},
		{
			name: "ended stream returns gone",
			prepare: func(st *store.InMemoryStore) {
				_, _ = st.EndStream("s1")
			},
			body:         `{"sequence":1,"duration":2.0,"path":"/segments/1.ts"}`,
			contentType:  "application/json",
			wantStatus:   http.StatusGone,
			wantContains: "stream ended",
		},
		{
			name:         "invalid json returns bad request",
			body:         `{"sequence":`,
			contentType:  "application/json",
			wantStatus:   http.StatusBadRequest,
			wantContains: "invalid json",
		},
		{
			name:         "invalid fields returns bad request",
			body:         `{"sequence":-1,"duration":2.0,"path":"/segments/1.ts"}`,
			contentType:  "application/json",
			wantStatus:   http.StatusBadRequest,
			wantContains: "invalid segment fields",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			st := store.NewInMemory(6)
			if tt.prepare != nil {
				tt.prepare(st)
			}
			s := newTestServer(st)

			req := httptest.NewRequest(http.MethodPost, "/streams/s1/renditions/720p/segments", bytes.NewBufferString(tt.body))
			if tt.contentType != "" {
				req.Header.Set("content-type", tt.contentType)
			}
			w := httptest.NewRecorder()
			s.Handler().ServeHTTP(w, req)

			if w.Code != tt.wantStatus {
				t.Fatalf("expected status %d got %d body=%q", tt.wantStatus, w.Code, w.Body.String())
			}
			if tt.wantContains != "" && !bytes.Contains(w.Body.Bytes(), []byte(tt.wantContains)) {
				t.Fatalf("expected body to contain %q got %q", tt.wantContains, w.Body.String())
			}
		})
	}
}

func TestServerRoutes_TableDriven(t *testing.T) {
	tests := []struct {
		name          string
		method        string
		path          string
		prepare       func(st *store.InMemoryStore)
		wantStatus    int
		wantHeaderKey string
		wantHeaderVal string
		wantContains  string
	}{
		{
			name:         "health endpoint",
			method:       http.MethodGet,
			path:         "/healthz",
			wantStatus:   http.StatusOK,
			wantContains: "ok",
		},
		{
			name:          "metrics endpoint",
			method:        http.MethodGet,
			path:          "/metrics",
			wantStatus:    http.StatusOK,
			wantHeaderKey: "content-type",
			wantHeaderVal: "text/plain; version=0.0.4; charset=utf-8",
			wantContains:  "hls_segments_registered_total",
		},
		{
			name: "playlist endpoint",
			method: http.MethodGet,
			path: "/streams/s1/renditions/720p/playlist.m3u8",
			prepare: func(st *store.InMemoryStore) {
				_, _ = st.RegisterSegment("s1", "720p", model.Segment{Sequence: 0, Duration: 2.0, Path: "/segments/0.ts"})
			},
			wantStatus:    http.StatusOK,
			wantHeaderKey: "content-type",
			wantHeaderVal: "application/vnd.apple.mpegurl; charset=utf-8",
			wantContains:  "#EXTM3U",
		},
		{
			name:       "end stream endpoint",
			method:     http.MethodPost,
			path:       "/streams/s1/end",
			wantStatus: http.StatusOK,
		},
		{
			name:       "unknown route",
			method:     http.MethodGet,
			path:       "/unknown",
			wantStatus: http.StatusNotFound,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			st := store.NewInMemory(6)
			if tt.prepare != nil {
				tt.prepare(st)
			}
			s := newTestServer(st)

			req := httptest.NewRequest(tt.method, tt.path, nil)
			w := httptest.NewRecorder()
			s.Handler().ServeHTTP(w, req)

			if w.Code != tt.wantStatus {
				t.Fatalf("expected status %d got %d body=%q", tt.wantStatus, w.Code, w.Body.String())
			}
			if tt.wantHeaderKey != "" {
				got := w.Header().Get(tt.wantHeaderKey)
				if got != tt.wantHeaderVal {
					t.Fatalf("expected header %s=%q got %q", tt.wantHeaderKey, tt.wantHeaderVal, got)
				}
			}
			if tt.wantContains != "" && !bytes.Contains(w.Body.Bytes(), []byte(tt.wantContains)) {
				t.Fatalf("expected body to contain %q got %q", tt.wantContains, w.Body.String())
			}
		})
	}
}
