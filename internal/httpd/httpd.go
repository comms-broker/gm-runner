// Package httpd serves the runner's HTTP listener: health, metrics, version and the AGPL source offer.
package httpd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
	"github.com/comms-broker/gm-runner/internal/metrics"
)

const (
	DefaultReadHeaderTimeout = 5 * time.Second
	DefaultReadTimeout       = 10 * time.Second
	DefaultWriteTimeout      = 15 * time.Second
	DefaultIdleTimeout       = 60 * time.Second
	DefaultMaxHeaderBytes    = 8 << 10
	allowed                  = "GET, HEAD"
)

type MetricsWriter interface {
	WriteText(w io.Writer) error
}

type Options struct {
	Metrics           MetricsWriter
	Version           *runnerv1.VersionResponse
	Logger            *slog.Logger
	ReadHeaderTimeout time.Duration
	ReadTimeout       time.Duration
	WriteTimeout      time.Duration
	IdleTimeout       time.Duration
	MaxHeaderBytes    int
}

type handler struct {
	metrics MetricsWriter
	version []byte
	source  string
	log     *slog.Logger
	routes  map[string]http.HandlerFunc
}

func NewHandler(o Options) (http.Handler, error) {
	if o.Metrics == nil {
		return nil, errors.New("httpd: Options.Metrics is required")
	}
	if o.Version == nil || o.Version.GetSourceUrl() == "" {
		return nil, errors.New("httpd: Options.Version with a source URL is required")
	}
	if o.Logger == nil {
		o.Logger = slog.New(slog.DiscardHandler)
	}
	raw, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(o.Version)
	if err != nil {
		return nil, err
	}
	var version bytes.Buffer
	if err := json.Compact(&version, raw); err != nil {
		return nil, err
	}
	h := &handler{metrics: o.Metrics, version: version.Bytes(), source: o.Version.GetSourceUrl(), log: o.Logger}
	h.routes = map[string]http.HandlerFunc{
		"/healthz": h.healthz,
		"/metrics": h.serveMetrics,
		"/version": h.serveVersion,
		"/source":  h.serveSource,
	}
	return h, nil
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Cache-Control", "no-store")
	route, ok := h.routes[r.URL.Path]
	if !ok {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", allowed)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	route(w, r)
}

func (h *handler) healthz(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_, _ = io.WriteString(w, `{"status":"ok"}`+"\n")
}

func (h *handler) serveMetrics(w http.ResponseWriter, _ *http.Request) {
	var buf bytes.Buffer
	if err := h.metrics.WriteText(&buf); err != nil {
		h.log.Error("metrics exposition failed", slog.String("event", "metrics_failed"))
		http.Error(w, "metrics unavailable", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", metrics.ContentType)
	_, _ = w.Write(buf.Bytes())
}

func (h *handler) serveVersion(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(h.version)
}

func (h *handler) serveSource(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Location", h.source)
	w.WriteHeader(http.StatusFound)
}

type Server struct{ srv *http.Server }

func New(o Options) (*Server, error) {
	hd, err := NewHandler(o)
	if err != nil {
		return nil, err
	}
	logger := o.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	srv := &http.Server{
		Handler:           hd,
		ReadHeaderTimeout: orDefault(o.ReadHeaderTimeout, DefaultReadHeaderTimeout),
		ReadTimeout:       orDefault(o.ReadTimeout, DefaultReadTimeout),
		WriteTimeout:      orDefault(o.WriteTimeout, DefaultWriteTimeout),
		IdleTimeout:       orDefault(o.IdleTimeout, DefaultIdleTimeout),
		MaxHeaderBytes:    DefaultMaxHeaderBytes,
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
	}
	if o.MaxHeaderBytes > 0 {
		srv.MaxHeaderBytes = o.MaxHeaderBytes
	}
	return &Server{srv: srv}, nil
}

func orDefault(d, def time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return def
}

func (s *Server) Serve(l net.Listener) error {
	err := s.srv.Serve(l)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func (s *Server) Shutdown(ctx context.Context) error {
	err := s.srv.Shutdown(ctx)
	if err != nil {
		_ = s.srv.Close()
	}
	return err
}
