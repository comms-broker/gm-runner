// Package awstest is an in-process AWS JSON 1.1 endpoint for EventBridge PutEvents and KMS Encrypt and Decrypt that records requests and can be scripted to fail.
package awstest

import (
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"time"
)

type Op string

const (
	OpPutEvents Op = "AWSEvents.PutEvents"
	OpEncrypt   Op = "TrentService.Encrypt"
	OpDecrypt   Op = "TrentService.Decrypt"
)

const (
	contentType  = "application/x-amz-json-1.1"
	maxBodyBytes = 2 << 20
	maxEntries   = 10
	maxPlaintext = 4096
	handleBytes  = 184
)

type Entry struct {
	EventID      string
	EventBusName string
	Source       string
	DetailType   string
	Detail       string
	Resources    []string
	Time         time.Time
}

type Request struct {
	Op      Op
	Service string
	Region  string
	Status  int
}

type KMSCall struct {
	Op                Op
	KeyID             string
	EncryptionContext map[string]string
}

type entryFailure struct {
	code    string
	message string
}

type requestFailure struct {
	op     Op
	status int
	code   string
}

type sealed struct {
	keyID     string
	context   map[string]string
	plaintext []byte
}

type Server struct {
	srv *httptest.Server

	mu          sync.Mutex
	entries     []Entry
	log         []Request
	kmsCalls    []KMSCall
	nextID      int
	failEntries []entryFailure
	failReqs    []requestFailure
	blobs       map[string]sealed
}

func New() *Server {
	s := &Server{blobs: make(map[string]sealed)}
	s.srv = httptest.NewServer(s.Handler())
	return s
}

func (s *Server) URL() string { return s.srv.URL }

func (s *Server) Close() { s.srv.Close() }

func (s *Server) Handler() http.Handler { return http.HandlerFunc(s.serve) }

func (s *Server) Entries() []Entry {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Entry, len(s.entries))
	for i, e := range s.entries {
		e.Resources = slices.Clone(e.Resources)
		out[i] = e
	}
	return out
}

func (s *Server) Requests() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.log)
}

func (s *Server) RequestsFor(op Op) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, r := range s.log {
		if r.Op == op {
			n++
		}
	}
	return n
}

func (s *Server) Log() []Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.log)
}

func (s *Server) KMSCalls() []KMSCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]KMSCall, len(s.kmsCalls))
	for i, c := range s.kmsCalls {
		c.EncryptionContext = maps.Clone(c.EncryptionContext)
		out[i] = c
	}
	return out
}

func (s *Server) FailNextEntries(n int, code, message string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for range n {
		s.failEntries = append(s.failEntries, entryFailure{code: code, message: message})
	}
}

func (s *Server) FailNextRequests(n, status int, code string) {
	s.FailNextFor("", n, status, code)
}

func (s *Server) FailNextFor(op Op, n, status int, code string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for range n {
		s.failReqs = append(s.failReqs, requestFailure{op: op, status: status, code: code})
	}
}

func (s *Server) Encrypt(keyID string, plaintext []byte, encryptionContext map[string]string) ([]byte, error) {
	if keyID == "" || len(plaintext) == 0 || len(plaintext) > maxPlaintext {
		return nil, fmt.Errorf("awstest: encrypt needs a key id and 1..%d plaintext bytes", maxPlaintext)
	}
	handle := make([]byte, handleBytes)
	_, _ = rand.Read(handle)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.blobs[string(handle)] = sealed{keyID: keyID, context: maps.Clone(encryptionContext), plaintext: slices.Clone(plaintext)}
	return handle, nil
}

type requestEntry struct {
	EventBusName *string  `json:"EventBusName"`
	Source       *string  `json:"Source"`
	DetailType   *string  `json:"DetailType"`
	Detail       *string  `json:"Detail"`
	Resources    []string `json:"Resources"`
	Time         *float64 `json:"Time"`
}

type responseEntry struct {
	EventID      string `json:"EventId,omitempty"`
	ErrorCode    string `json:"ErrorCode,omitempty"`
	ErrorMessage string `json:"ErrorMessage,omitempty"`
}

func (s *Server) serve(w http.ResponseWriter, r *http.Request) {
	op := Op(r.Header.Get("X-Amz-Target"))
	service, region := credentialScope(r.Header.Get("Authorization"))
	status := s.handle(w, r, op)
	s.mu.Lock()
	s.log = append(s.log, Request{Op: op, Service: service, Region: region, Status: status})
	s.mu.Unlock()
}

func (s *Server) handle(w http.ResponseWriter, r *http.Request, op Op) int {
	if r.Method != http.MethodPost {
		return writeError(w, http.StatusMethodNotAllowed, "UnsupportedOperation", "method not allowed")
	}
	if op != OpPutEvents && op != OpEncrypt && op != OpDecrypt {
		return writeError(w, http.StatusBadRequest, "UnknownOperationException", "unsupported target")
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBodyBytes+1))
	if err != nil || len(body) > maxBodyBytes {
		return writeError(w, http.StatusRequestEntityTooLarge, "ValidationException", "request too large or unreadable")
	}
	if fail := s.takeRequestFailure(op); fail != nil {
		return writeError(w, fail.status, fail.code, "scripted failure")
	}
	switch op {
	case OpPutEvents:
		return s.putEvents(w, body)
	case OpEncrypt:
		return s.encrypt(w, body)
	default:
		return s.decrypt(w, body)
	}
}

func (s *Server) takeRequestFailure(op Op) *requestFailure {
	s.mu.Lock()
	defer s.mu.Unlock()
	i := slices.IndexFunc(s.failReqs, func(f requestFailure) bool { return f.op == "" || f.op == op })
	if i < 0 {
		return nil
	}
	f := s.failReqs[i]
	s.failReqs = slices.Delete(s.failReqs, i, i+1)
	return &f
}

func (s *Server) putEvents(w http.ResponseWriter, body []byte) int {
	var req struct {
		Entries []requestEntry `json:"Entries"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return writeError(w, http.StatusBadRequest, "SerializationException", "malformed request body")
	}
	if len(req.Entries) == 0 || len(req.Entries) > maxEntries {
		return writeError(w, http.StatusBadRequest, "ValidationException", fmt.Sprintf("entries must number 1..%d", maxEntries))
	}
	s.mu.Lock()
	out := make([]responseEntry, len(req.Entries))
	failed := 0
	for i, in := range req.Entries {
		out[i] = s.acceptLocked(in)
		if out[i].ErrorCode != "" {
			failed++
		}
	}
	s.mu.Unlock()
	return writeJSON(w, struct {
		Entries          []responseEntry `json:"Entries"`
		FailedEntryCount int             `json:"FailedEntryCount"`
	}{Entries: out, FailedEntryCount: failed})
}

func (s *Server) acceptLocked(in requestEntry) responseEntry {
	if len(s.failEntries) > 0 {
		f := s.failEntries[0]
		s.failEntries = s.failEntries[1:]
		return responseEntry{ErrorCode: f.code, ErrorMessage: f.message}
	}
	if in.Source == nil || *in.Source == "" || in.DetailType == nil || *in.DetailType == "" {
		return responseEntry{ErrorCode: "InvalidArgument", ErrorMessage: "Source and DetailType are required"}
	}
	if in.Detail == nil {
		return responseEntry{ErrorCode: "InvalidArgument", ErrorMessage: "Detail is required"}
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal([]byte(*in.Detail), &obj); err != nil || obj == nil {
		return responseEntry{ErrorCode: "MalformedDetail", ErrorMessage: "Detail is malformed"}
	}
	s.nextID++
	e := Entry{
		EventID:    fmt.Sprintf("00000000-0000-4000-8000-%012d", s.nextID),
		Source:     *in.Source,
		DetailType: *in.DetailType,
		Detail:     *in.Detail,
		Resources:  slices.Clone(in.Resources),
	}
	if in.EventBusName != nil {
		e.EventBusName = *in.EventBusName
	}
	if in.Time != nil {
		sec := int64(*in.Time)
		e.Time = time.Unix(sec, int64((*in.Time-float64(sec))*1e9)).UTC()
	}
	s.entries = append(s.entries, e)
	return responseEntry{EventID: e.EventID}
}

type kmsRequest struct {
	KeyID             string            `json:"KeyId"`
	Plaintext         []byte            `json:"Plaintext"`
	CiphertextBlob    []byte            `json:"CiphertextBlob"`
	EncryptionContext map[string]string `json:"EncryptionContext"`
}

func (s *Server) encrypt(w http.ResponseWriter, body []byte) int {
	var req kmsRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return writeError(w, http.StatusBadRequest, "SerializationException", "malformed request body")
	}
	s.recordKMS(OpEncrypt, req)
	blob, err := s.Encrypt(req.KeyID, req.Plaintext, req.EncryptionContext)
	if err != nil {
		return writeError(w, http.StatusBadRequest, "ValidationException", err.Error())
	}
	return writeJSON(w, map[string]any{"CiphertextBlob": blob, "KeyId": req.KeyID, "EncryptionAlgorithm": "SYMMETRIC_DEFAULT"})
}

func (s *Server) decrypt(w http.ResponseWriter, body []byte) int {
	var req kmsRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return writeError(w, http.StatusBadRequest, "SerializationException", "malformed request body")
	}
	s.recordKMS(OpDecrypt, req)
	if len(req.CiphertextBlob) == 0 {
		return writeError(w, http.StatusBadRequest, "ValidationException", "CiphertextBlob is required")
	}
	s.mu.Lock()
	rec, ok := s.blobs[string(req.CiphertextBlob)]
	s.mu.Unlock()
	switch {
	case !ok:
		return writeError(w, http.StatusBadRequest, "InvalidCiphertextException", "ciphertext is not valid")
	case req.KeyID != "" && req.KeyID != rec.keyID:
		return writeError(w, http.StatusBadRequest, "IncorrectKeyException", "the key does not match the ciphertext")
	case !maps.Equal(req.EncryptionContext, rec.context):
		return writeError(w, http.StatusBadRequest, "InvalidCiphertextException", "encryption context does not match")
	}
	return writeJSON(w, map[string]any{"Plaintext": rec.plaintext, "KeyId": rec.keyID, "EncryptionAlgorithm": "SYMMETRIC_DEFAULT"})
}

func (s *Server) recordKMS(op Op, req kmsRequest) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.kmsCalls = append(s.kmsCalls, KMSCall{Op: op, KeyID: req.KeyID, EncryptionContext: maps.Clone(req.EncryptionContext)})
}

func credentialScope(auth string) (service, region string) {
	_, rest, ok := strings.Cut(auth, "Credential=")
	if !ok {
		return "", ""
	}
	cred, _, _ := strings.Cut(rest, ",")
	parts := strings.Split(cred, "/")
	if len(parts) != 5 {
		return "", ""
	}
	return parts[3], parts[2]
}

func writeJSON(w http.ResponseWriter, v any) int {
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("X-Amzn-RequestId", fmt.Sprintf("awstest-%d", time.Now().UnixNano()))
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(v)
	return http.StatusOK
}

func writeError(w http.ResponseWriter, status int, code, message string) int {
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("X-Amzn-ErrorType", code)
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"__type": code, "message": message})
	return status
}
