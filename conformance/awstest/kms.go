// Copyright 2026 comms.broker
// SPDX-License-Identifier: Apache-2.0

package awstest

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"
)

type KMSCall struct {
	KeyID             string
	EncryptionContext map[string]string
}

type wrappedKey struct {
	keyID     string
	context   map[string]string
	plaintext []byte
}

var (
	ErrUnknownKey = errors.New("awstest: unknown KMS key")
	errBadInput   = errors.New("awstest: invalid KMS input")
)

func (s *Server) AddKey(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.keys[id] = true
}

func (s *Server) KeyARN(id string) string {
	return "arn:aws:kms:" + s.region + ":" + s.account + ":key/" + id
}

func (s *Server) Encrypt(keyID string, plaintext []byte, encryptionContext map[string]string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.encryptLocked(keyID, plaintext, encryptionContext)
}

func (s *Server) Decrypts() []KMSCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]KMSCall, len(s.decrypts))
	for i, c := range s.decrypts {
		c.EncryptionContext = maps.Clone(c.EncryptionContext)
		out[i] = c
	}
	return out
}

func (s *Server) resolveLocked(given string) (string, bool) {
	if given == "" {
		return "", false
	}
	for id := range s.keys {
		if given == id || given == s.KeyARN(id) {
			return id, true
		}
	}
	return "", false
}

func (s *Server) encryptLocked(keyID string, plaintext []byte, ec map[string]string) ([]byte, error) {
	id, ok := s.resolveLocked(keyID)
	if !ok {
		return nil, ErrUnknownKey
	}
	if len(plaintext) == 0 || len(plaintext) > 4096 {
		return nil, errBadInput
	}
	blob := make([]byte, 48)
	_, _ = rand.Read(blob)
	s.wrapped[string(blob)] = wrappedKey{keyID: id, context: maps.Clone(ec), plaintext: slices.Clone(plaintext)}
	return blob, nil
}

type kmsRequest struct {
	KeyID             string            `json:"KeyId"`
	Plaintext         []byte            `json:"Plaintext"`
	CiphertextBlob    []byte            `json:"CiphertextBlob"`
	EncryptionContext map[string]string `json:"EncryptionContext"`
}

type encryptOutput struct {
	CiphertextBlob      []byte `json:"CiphertextBlob"`
	KeyID               string `json:"KeyId"`
	EncryptionAlgorithm string `json:"EncryptionAlgorithm"`
}

type decryptOutput struct {
	Plaintext           []byte `json:"Plaintext"`
	KeyID               string `json:"KeyId"`
	EncryptionAlgorithm string `json:"EncryptionAlgorithm"`
}

func (s *Server) kms(op string, body []byte) (any, *Failure) {
	var req kmsRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return nil, badRequest("SerializationException", "malformed request body")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch op {
	case "Encrypt":
		blob, err := s.encryptLocked(req.KeyID, req.Plaintext, req.EncryptionContext)
		switch {
		case errors.Is(err, ErrUnknownKey):
			return nil, badRequest("NotFoundException", "key not found")
		case err != nil:
			return nil, badRequest("ValidationException", "plaintext must be 1 to 4096 bytes")
		}
		id, _ := s.resolveLocked(req.KeyID)
		return encryptOutput{CiphertextBlob: blob, KeyID: s.KeyARN(id), EncryptionAlgorithm: "SYMMETRIC_DEFAULT"}, nil
	case "Decrypt":
		s.decrypts = append(s.decrypts, KMSCall{KeyID: req.KeyID, EncryptionContext: maps.Clone(req.EncryptionContext)})
		w, ok := s.wrapped[string(req.CiphertextBlob)]
		if !ok {
			return nil, badRequest("InvalidCiphertextException", "ciphertext not recognised")
		}
		if req.KeyID != "" {
			if id, known := s.resolveLocked(req.KeyID); !known {
				return nil, badRequest("NotFoundException", "key not found")
			} else if id != w.keyID {
				return nil, badRequest("IncorrectKeyException", "the ciphertext was encrypted under another key")
			}
		}
		if !equalContext(w.context, req.EncryptionContext) {
			return nil, badRequest("InvalidCiphertextException", "encryption context mismatch")
		}
		return decryptOutput{Plaintext: slices.Clone(w.plaintext), KeyID: s.KeyARN(w.keyID), EncryptionAlgorithm: "SYMMETRIC_DEFAULT"}, nil
	}
	return nil, badRequest("UnknownOperationException", "unsupported target: "+strings.ToLower(op))
}

func equalContext(a, b map[string]string) bool {
	return maps.Equal(a, b)
}
