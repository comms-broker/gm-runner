package awstest

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

func post(t *testing.T, s *Server, target, body string) (int, map[string]any) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, s.URL(), strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Amz-Target", target)
	req.Header.Set("Content-Type", contentType)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, out
}

func TestProtocol(t *testing.T) {
	s := New()
	defer s.Close()

	if code, out := post(t, s, "AWSEvents.PutRule", `{}`); code != http.StatusBadRequest || out["__type"] != "UnknownOperationException" {
		t.Fatalf("unknown target: %d %v", code, out)
	}
	if code, out := post(t, s, string(OpPutEvents), `{`); code != http.StatusBadRequest || out["__type"] != "SerializationException" {
		t.Fatalf("malformed body: %d %v", code, out)
	}
	if code, _ := post(t, s, string(OpPutEvents), `{"Entries":[]}`); code != http.StatusBadRequest {
		t.Fatalf("empty entries: %d", code)
	}
	eleven := `{"Entries":[` + strings.Repeat(`{"Source":"s","DetailType":"d","Detail":"{}"},`, 10) + `{"Source":"s","DetailType":"d","Detail":"{}"}]}`
	if code, _ := post(t, s, string(OpPutEvents), eleven); code != http.StatusBadRequest {
		t.Fatalf("eleven entries: %d", code)
	}

	code, out := post(t, s, string(OpPutEvents), `{"Entries":[
		{"EventBusName":"bus","Source":"s","DetailType":"d","Detail":"{\"a\":1}","Resources":["r"],"Time":1700000000.5},
		{"Source":"s","DetailType":"d","Detail":"[1]"},
		{"Source":"","DetailType":"d","Detail":"{}"}]}`)
	if code != http.StatusOK || out["FailedEntryCount"] != float64(2) {
		t.Fatalf("mixed batch: %d %v", code, out)
	}
	entries := out["Entries"].([]any)
	if entries[0].(map[string]any)["EventId"] == "" || entries[1].(map[string]any)["ErrorCode"] != "MalformedDetail" || entries[2].(map[string]any)["ErrorCode"] != "InvalidArgument" {
		t.Fatalf("entries: %v", entries)
	}
	got := s.Entries()
	if len(got) != 1 || got[0].EventBusName != "bus" || got[0].Detail != `{"a":1}` || got[0].Resources[0] != "r" || got[0].Time.UnixMilli() != 1700000000500 {
		t.Fatalf("recorded %+v", got)
	}
	if s.Requests() != 5 {
		t.Fatalf("requests = %d", s.Requests())
	}
}

func TestScriptedFailures(t *testing.T) {
	s := New()
	defer s.Close()
	one := `{"Entries":[{"Source":"s","DetailType":"d","Detail":"{}"}]}`

	s.FailNextRequests(1, http.StatusServiceUnavailable, "ServiceUnavailable")
	if code, out := post(t, s, string(OpPutEvents), one); code != http.StatusServiceUnavailable || out["__type"] != "ServiceUnavailable" {
		t.Fatalf("scripted request failure: %d %v", code, out)
	}
	s.FailNextEntries(1, "ThrottlingException", "slow down")
	if code, out := post(t, s, string(OpPutEvents), one); code != http.StatusOK || out["FailedEntryCount"] != float64(1) {
		t.Fatalf("scripted entry failure: %d %v", code, out)
	}
	if code, out := post(t, s, string(OpPutEvents), one); code != http.StatusOK || out["FailedEntryCount"] != float64(0) {
		t.Fatalf("after script: %d %v", code, out)
	}
	if len(s.Entries()) != 1 {
		t.Fatalf("entries = %d", len(s.Entries()))
	}

	resp, err := http.Get(s.URL())
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("GET status = %d", resp.StatusCode)
	}
}

func TestKMSProtocol(t *testing.T) {
	s := New()
	defer s.Close()
	ec := `{"cb:tenant":"ten_0123456789abcdef"}`
	enc := string(OpEncrypt)
	dec := string(OpDecrypt)

	if code, out := post(t, s, enc, `{`); code != http.StatusBadRequest || out["__type"] != "SerializationException" {
		t.Fatalf("malformed encrypt: %d %v", code, out)
	}
	if code, out := post(t, s, enc, `{"Plaintext":"AQID"}`); code != http.StatusBadRequest || out["__type"] != "ValidationException" {
		t.Fatalf("encrypt without key: %d %v", code, out)
	}
	code, out := post(t, s, enc, `{"KeyId":"key-a","Plaintext":"AQID","EncryptionContext":`+ec+`}`)
	blob, _ := out["CiphertextBlob"].(string)
	if code != http.StatusOK || blob == "" || out["KeyId"] != "key-a" {
		t.Fatalf("encrypt: %d %v", code, out)
	}
	code, out = post(t, s, dec, `{"KeyId":"key-a","CiphertextBlob":"`+blob+`","EncryptionContext":`+ec+`}`)
	if code != http.StatusOK || out["Plaintext"] != "AQID" {
		t.Fatalf("decrypt: %d %v", code, out)
	}
	code, out = post(t, s, dec, `{"CiphertextBlob":"`+blob+`","EncryptionContext":`+ec+`}`)
	if code != http.StatusOK || out["KeyId"] != "key-a" {
		t.Fatalf("decrypt without key id: %d %v", code, out)
	}
	if code, out := post(t, s, dec, `{"KeyId":"key-b","CiphertextBlob":"`+blob+`","EncryptionContext":`+ec+`}`); code != http.StatusBadRequest || out["__type"] != "IncorrectKeyException" {
		t.Fatalf("wrong key: %d %v", code, out)
	}
	for _, wrong := range []string{`{"cb:tenant":"ten_ffffffffffffffff"}`, `{}`, `{"cb:tenant":"ten_0123456789abcdef","x":"y"}`} {
		if code, out := post(t, s, dec, `{"KeyId":"key-a","CiphertextBlob":"`+blob+`","EncryptionContext":`+wrong+`}`); code != http.StatusBadRequest || out["__type"] != "InvalidCiphertextException" {
			t.Fatalf("wrong context %s: %d %v", wrong, code, out)
		}
	}
	if code, out := post(t, s, dec, `{"KeyId":"key-a","CiphertextBlob":"AAAA"}`); code != http.StatusBadRequest || out["__type"] != "InvalidCiphertextException" {
		t.Fatalf("unknown blob: %d %v", code, out)
	}
	if code, out := post(t, s, dec, `{"KeyId":"key-a"}`); code != http.StatusBadRequest || out["__type"] != "ValidationException" {
		t.Fatalf("missing blob: %d %v", code, out)
	}

	plain, err := s.Encrypt("key-a", []byte("secret"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(plain) < 32 || len(plain) > 4096 {
		t.Fatalf("a ciphertext of %d bytes does not fit accounts.wrapped_key (32 to 4096 bytes)", len(plain))
	}
	if code, out := post(t, s, dec, `{"KeyId":"key-a","CiphertextBlob":"`+base64.StdEncoding.EncodeToString(plain)+`"}`); code != http.StatusOK || out["Plaintext"] != base64.StdEncoding.EncodeToString([]byte("secret")) {
		t.Fatalf("direct encrypt without context: %d %v", code, out)
	}
	if _, err := s.Encrypt("", []byte("x"), nil); err == nil {
		t.Fatal("encrypt accepted an empty key id")
	}
	if _, err := s.Encrypt("k", make([]byte, maxPlaintext+1), nil); err == nil {
		t.Fatal("encrypt accepted an oversized plaintext")
	}

	calls := s.KMSCalls()
	if len(calls) < 2 || calls[0].Op != OpEncrypt || calls[1].Op != OpEncrypt || calls[2].Op != OpDecrypt || calls[2].KeyID != "key-a" || calls[2].EncryptionContext["cb:tenant"] != "ten_0123456789abcdef" {
		t.Fatalf("kms calls: %+v", calls)
	}
	if s.RequestsFor(OpEncrypt) != 3 || s.RequestsFor(OpPutEvents) != 0 {
		t.Fatalf("requests by op: encrypt=%d put=%d", s.RequestsFor(OpEncrypt), s.RequestsFor(OpPutEvents))
	}
}

func TestScriptedFailuresPerOperation(t *testing.T) {
	s := New()
	defer s.Close()
	put := `{"Entries":[{"Source":"s","DetailType":"d","Detail":"{}"}]}`
	blob, _ := s.Encrypt("k", []byte("p"), nil)
	decrypt := `{"CiphertextBlob":"` + base64.StdEncoding.EncodeToString(blob) + `"}`

	s.FailNextFor(OpDecrypt, 1, http.StatusServiceUnavailable, "KMSInternalException")
	if code, _ := post(t, s, string(OpPutEvents), put); code != http.StatusOK {
		t.Fatalf("decrypt-only failure hit PutEvents: %d", code)
	}
	if code, out := post(t, s, string(OpDecrypt), decrypt); code != http.StatusServiceUnavailable || out["__type"] != "KMSInternalException" {
		t.Fatalf("scripted decrypt failure: %d %v", code, out)
	}
	if code, _ := post(t, s, string(OpDecrypt), decrypt); code != http.StatusOK {
		t.Fatalf("decrypt after script: %d", code)
	}
	s.FailNextRequests(1, http.StatusInternalServerError, "InternalFailure")
	if code, _ := post(t, s, string(OpDecrypt), decrypt); code != http.StatusInternalServerError {
		t.Fatalf("any-op failure on decrypt: %d", code)
	}
	log := s.Log()
	if got := log[len(log)-1]; got.Op != OpDecrypt || got.Status != http.StatusInternalServerError {
		t.Fatalf("log tail: %+v", got)
	}
}

func TestCredentialScope(t *testing.T) {
	service, region := credentialScope("AWS4-HMAC-SHA256 Credential=AKID/20260101/eu-west-1/kms/aws4_request, SignedHeaders=host, Signature=ab")
	if service != "kms" || region != "eu-west-1" {
		t.Fatalf("scope = %s %s", service, region)
	}
	if service, region := credentialScope("Bearer x"); service != "" || region != "" {
		t.Fatalf("scope of a non-SigV4 header = %s %s", service, region)
	}
}
