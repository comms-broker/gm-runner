package transport

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestValidateEvent(t *testing.T) {
	base := Event{Source: "gm.runner", DetailType: "session.ready", Detail: []byte(`{"account":"a"}`), Resources: []string{"arn:x"}}
	cases := []struct {
		name string
		edit func(*Event)
		ok   bool
	}{
		{"valid", func(*Event) {}, true},
		{"no source", func(e *Event) { e.Source = "" }, false},
		{"aws source", func(e *Event) { e.Source = "aws.s3" }, false},
		{"no detail type", func(e *Event) { e.DetailType = "" }, false},
		{"array detail", func(e *Event) { e.Detail = []byte(`[1]`) }, false},
		{"null detail", func(e *Event) { e.Detail = []byte(`null`) }, false},
		{"broken detail", func(e *Event) { e.Detail = []byte(`{`) }, false},
		{"empty resource", func(e *Event) { e.Resources = []string{""} }, false},
		{"oversized", func(e *Event) { e.Detail = []byte(`{"a":"` + strings.Repeat("x", MaxEventEntrySize) + `"}`) }, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := base
			tc.edit(&e)
			if err := ValidateEvent(e); tc.ok != (err == nil) {
				t.Fatalf("ValidateEvent error = %v, want ok=%v", err, tc.ok)
			}
		})
	}
}

func TestValidateDecryptAndEncrypt(t *testing.T) {
	ec := map[string]string{"cb:tenant": "ten_0123456789abcdef"}
	ct := []byte{1, 2, 3}
	cases := []struct {
		name string
		key  string
		data []byte
		ec   map[string]string
		ok   bool
	}{
		{"valid", "alias/k", ct, ec, true},
		{"no context", "alias/k", ct, nil, true},
		{"empty key", "", ct, ec, false},
		{"long key", strings.Repeat("k", MaxKeyIDBytes+1), ct, ec, false},
		{"invalid utf8 key", string([]byte{0xff}), ct, ec, false},
		{"empty data", "k", nil, ec, false},
		{"empty context key", "k", ct, map[string]string{"": "v"}, false},
		{"invalid utf8 context value", "k", ct, map[string]string{"a": string([]byte{0xff})}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateDecrypt(tc.key, tc.data, tc.ec)
			if tc.ok != (err == nil) {
				t.Fatalf("ValidateDecrypt = %v, want ok=%v", err, tc.ok)
			}
			if err != nil && (!errors.Is(err, ErrInvalid) || IsRetryable(err)) {
				t.Fatalf("error %v is not a permanent ErrInvalid", err)
			}
			if tc.ok != (ValidateEncrypt(tc.key, tc.data, tc.ec) == nil) {
				t.Fatalf("ValidateEncrypt disagrees with ValidateDecrypt for %s", tc.name)
			}
		})
	}
	if ValidateDecrypt("k", make([]byte, MaxCiphertextBytes), nil) != nil || ValidateDecrypt("k", make([]byte, MaxCiphertextBytes+1), nil) == nil {
		t.Fatal("ciphertext bound wrong")
	}
	if ValidateEncrypt("k", make([]byte, MaxPlaintextBytes), nil) != nil || ValidateEncrypt("k", make([]byte, MaxPlaintextBytes+1), nil) == nil {
		t.Fatal("plaintext bound wrong")
	}
}

func TestSystemClock(t *testing.T) {
	before := time.Now()
	if SystemClock.Now().Before(before) {
		t.Fatal("system clock behind time.Now")
	}
	timer := SystemClock.NewTimer(time.Millisecond)
	select {
	case <-timer.C():
	case <-time.After(5 * time.Second):
		t.Fatal("timer did not fire")
	}
	if timer.Stop() {
		t.Fatal("Stop reported a fired timer as stopped")
	}
	stopped := SystemClock.NewTimer(time.Hour)
	if !stopped.Stop() {
		t.Fatal("Stop did not stop a pending timer")
	}
}

func TestErrorClassification(t *testing.T) {
	cause := errors.New("boom")
	r := Retryable("op", cause)
	if !IsRetryable(r) || IsPermanent(r) || !errors.Is(r, cause) {
		t.Fatalf("Retryable classification wrong: %v", r)
	}
	p := Permanent("op", cause)
	if IsRetryable(p) || !IsPermanent(p) || !errors.Is(p, cause) {
		t.Fatalf("Permanent classification wrong: %v", p)
	}
	var pe *PermanentError
	if errors.As(Permanent("outer", r), &pe) || IsRetryable(Retryable("outer", p)) {
		t.Fatal("reclassifying an already classified error changed its class")
	}
	if Retryable("op", nil) != nil || Permanent("op", nil) != nil || IsPermanent(nil) {
		t.Fatal("nil handling wrong")
	}
}
