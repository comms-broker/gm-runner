// Copyright 2026 comms.broker
// SPDX-License-Identifier: Apache-2.0

// Package awstest is one local HTTP endpoint speaking enough EventBridge, KMS and S3 to stand in for AWS_ENDPOINT_URL.
package awstest

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
)

const (
	ServiceEventBridge = "events"
	ServiceKMS         = "kms"
	ServiceS3          = "s3"

	jsonContentType = "application/x-amz-json-1.1"
	maxJSONBody     = 2 << 20

	DefaultMaxObjectBytes = 256 << 20
)

type Request struct {
	Service     string
	Operation   string
	Bucket      string
	Key         string
	AccessKeyID string
	Status      int
}

type Failure struct {
	Status  int
	Code    string
	Message string
}

type Option func(*Server)

func WithBuckets(names ...string) Option {
	return func(s *Server) {
		for _, n := range names {
			s.buckets[n] = newBucket()
		}
	}
}

func WithKeys(ids ...string) Option {
	return func(s *Server) {
		for _, id := range ids {
			s.keys[id] = true
		}
	}
}

func WithRegion(region string) Option { return func(s *Server) { s.region = region } }

func WithAccount(account string) Option { return func(s *Server) { s.account = account } }

func WithMaxObjectBytes(n int64) Option { return func(s *Server) { s.maxObject = n } }

type Server struct {
	srv       *httptest.Server
	region    string
	account   string
	maxObject int64
	ids       atomic.Uint64

	mu          sync.Mutex
	requests    []Request
	failures    map[string][]Failure
	failEntries []Failure
	entries     []Entry
	keys        map[string]bool
	wrapped     map[string]wrappedKey
	decrypts    []KMSCall
	buckets     map[string]*bucket
}

func New(opts ...Option) *Server {
	s := newServer(opts...)
	s.srv = httptest.NewServer(s.Handler())
	return s
}

func newServer(opts ...Option) *Server {
	s := &Server{
		region:    "eu-west-1",
		account:   "000000000000",
		maxObject: DefaultMaxObjectBytes,
		failures:  make(map[string][]Failure),
		keys:      make(map[string]bool),
		wrapped:   make(map[string]wrappedKey),
		buckets:   make(map[string]*bucket),
	}
	for _, o := range opts {
		o(s)
	}
	return s
}

func (s *Server) URL() string { return s.srv.URL }

func (s *Server) Close() { s.srv.Close() }

func (s *Server) Handler() http.Handler { return http.HandlerFunc(s.serve) }

func (s *Server) Requests() []Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.requests)
}

func (s *Server) Count(operation string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, r := range s.requests {
		if r.Operation == operation {
			n++
		}
	}
	return n
}

func (s *Server) FailNext(operation string, n int, f Failure) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for range n {
		s.failures[operation] = append(s.failures[operation], f)
	}
}

func (s *Server) takeFailure(operation string) (Failure, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	q := s.failures[operation]
	if len(q) == 0 {
		return Failure{}, false
	}
	s.failures[operation] = q[1:]
	return q[0], true
}

func (s *Server) record(r Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests = append(s.requests, r)
}

func (s *Server) nextID(prefix string) string {
	return fmt.Sprintf("%s-%016x", prefix, s.ids.Add(1))
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(status int) {
	if w.status == 0 {
		w.status = status
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *statusWriter) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(b)
}

func (s *Server) serve(w http.ResponseWriter, r *http.Request) {
	sw := &statusWriter{ResponseWriter: w}
	rec := Request{AccessKeyID: accessKeyID(r.Header.Get("Authorization"))}
	target := r.Header.Get("X-Amz-Target")
	switch {
	case strings.HasPrefix(target, "AWSEvents."):
		rec.Service, rec.Operation = ServiceEventBridge, strings.TrimPrefix(target, "AWSEvents.")
		s.serveJSON(sw, r, rec.Operation, s.eventBridge)
	case strings.HasPrefix(target, "TrentService."):
		rec.Service, rec.Operation = ServiceKMS, strings.TrimPrefix(target, "TrentService.")
		s.serveJSON(sw, r, rec.Operation, s.kms)
	default:
		rec.Service = ServiceS3
		s.serveS3(sw, r, &rec)
	}
	rec.Status = sw.status
	s.record(rec)
}

func (s *Server) serveJSON(w http.ResponseWriter, r *http.Request, op string, h func(op string, body []byte) (any, *Failure)) {
	if r.Method != http.MethodPost {
		writeJSONError(w, Failure{Status: http.StatusMethodNotAllowed, Code: "UnsupportedOperation", Message: "method not allowed"})
		return
	}
	body, err := readLimited(r, maxJSONBody)
	if err != nil {
		writeJSONError(w, Failure{Status: http.StatusRequestEntityTooLarge, Code: "ValidationException", Message: "request too large or unreadable"})
		return
	}
	if f, ok := s.takeFailure(op); ok {
		writeJSONError(w, f)
		return
	}
	out, fail := h(op, body)
	if fail != nil {
		writeJSONError(w, *fail)
		return
	}
	w.Header().Set("Content-Type", jsonContentType)
	w.Header().Set("X-Amzn-RequestId", s.nextID("req"))
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(out)
}

func writeJSONError(w http.ResponseWriter, f Failure) {
	if f.Message == "" {
		f.Message = "scripted failure"
	}
	w.Header().Set("Content-Type", jsonContentType)
	w.Header().Set("X-Amzn-ErrorType", f.Code)
	w.WriteHeader(f.Status)
	_ = json.NewEncoder(w).Encode(map[string]string{"__type": f.Code, "message": f.Message})
}

func badRequest(code, message string) *Failure {
	return &Failure{Status: http.StatusBadRequest, Code: code, Message: message}
}

func readLimited(r *http.Request, limit int64) ([]byte, error) {
	body, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(body)) > limit {
		return nil, fmt.Errorf("body exceeds %d bytes", limit)
	}
	return body, nil
}

func accessKeyID(auth string) string {
	_, rest, ok := strings.Cut(auth, "Credential=")
	if !ok {
		return ""
	}
	id, _, _ := strings.Cut(rest, "/")
	return id
}
