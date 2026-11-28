// Copyright 2026 comms.broker
// SPDX-License-Identifier: Apache-2.0

package awstest

import (
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"time"
)

const maxEntries = 10

type Entry struct {
	EventID      string
	EventBusName string
	Source       string
	DetailType   string
	Detail       string
	Resources    []string
	Time         time.Time
}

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

func (s *Server) FailNextEntries(n int, code, message string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for range n {
		s.failEntries = append(s.failEntries, Failure{Code: code, Message: message})
	}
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

type putEventsOutput struct {
	Entries          []responseEntry `json:"Entries"`
	FailedEntryCount int             `json:"FailedEntryCount"`
}

func (s *Server) eventBridge(op string, body []byte) (any, *Failure) {
	if op != "PutEvents" {
		return nil, badRequest("UnknownOperationException", "unsupported target")
	}
	var req struct {
		Entries []requestEntry `json:"Entries"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return nil, badRequest("SerializationException", "malformed request body")
	}
	if len(req.Entries) == 0 || len(req.Entries) > maxEntries {
		return nil, &Failure{Status: http.StatusBadRequest, Code: "ValidationException", Message: fmt.Sprintf("entries must number 1..%d", maxEntries)}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out := putEventsOutput{Entries: make([]responseEntry, len(req.Entries))}
	for i, in := range req.Entries {
		out.Entries[i] = s.acceptLocked(in)
		if out.Entries[i].ErrorCode != "" {
			out.FailedEntryCount++
		}
	}
	return out, nil
}

func (s *Server) acceptLocked(in requestEntry) responseEntry {
	if len(s.failEntries) > 0 {
		f := s.failEntries[0]
		s.failEntries = s.failEntries[1:]
		return responseEntry{ErrorCode: f.Code, ErrorMessage: f.Message}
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
	e := Entry{
		EventID:    fmt.Sprintf("00000000-0000-4000-8000-%012d", len(s.entries)+1),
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
