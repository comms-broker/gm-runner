package transport

import (
	"encoding/json"
	"strings"
	"unicode/utf8"
)

const (
	MaxEventEntrySize  = 256 * 1024
	MaxEventSource     = 256
	MaxEventDetailType = 128
	MaxKeyIDBytes      = 2048
	MaxCiphertextBytes = 6144
	MaxPlaintextBytes  = 4096
)

func ValidateEvent(e Event) error {
	if e.Source == "" || len(e.Source) > MaxEventSource || !utf8.ValidString(e.Source) {
		return invalid("event source must be 1..%d bytes of UTF-8", MaxEventSource)
	}
	if strings.HasPrefix(strings.ToLower(e.Source), "aws.") {
		return invalid("event source prefix aws. is reserved")
	}
	if e.DetailType == "" || utf8.RuneCountInString(e.DetailType) > MaxEventDetailType || !utf8.ValidString(e.DetailType) {
		return invalid("event detail type must be 1..%d characters of UTF-8", MaxEventDetailType)
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(e.Detail, &obj); err != nil || obj == nil {
		return invalid("event detail must be a JSON object")
	}
	size := len(e.Source) + len(e.DetailType) + len(e.Detail)
	for _, r := range e.Resources {
		if r == "" || !utf8.ValidString(r) {
			return invalid("event resource must be non-empty UTF-8")
		}
		size += len(r)
	}
	if size > MaxEventEntrySize {
		return invalid("event entry size %d exceeds %d bytes", size, MaxEventEntrySize)
	}
	return nil
}

func ValidateDecrypt(keyID string, ciphertext []byte, encryptionContext map[string]string) error {
	if keyID == "" || len(keyID) > MaxKeyIDBytes || !utf8.ValidString(keyID) {
		return invalid("key id must be 1..%d bytes of UTF-8", MaxKeyIDBytes)
	}
	if len(ciphertext) == 0 || len(ciphertext) > MaxCiphertextBytes {
		return invalid("ciphertext length %d outside 1..%d", len(ciphertext), MaxCiphertextBytes)
	}
	return validateContext(encryptionContext)
}

func ValidateEncrypt(keyID string, plaintext []byte, encryptionContext map[string]string) error {
	if keyID == "" || len(keyID) > MaxKeyIDBytes || !utf8.ValidString(keyID) {
		return invalid("key id must be 1..%d bytes of UTF-8", MaxKeyIDBytes)
	}
	if len(plaintext) == 0 || len(plaintext) > MaxPlaintextBytes {
		return invalid("plaintext length %d outside 1..%d", len(plaintext), MaxPlaintextBytes)
	}
	return validateContext(encryptionContext)
}

func validateContext(ec map[string]string) error {
	for k, v := range ec {
		if k == "" || !utf8.ValidString(k) || !utf8.ValidString(v) {
			return invalid("encryption context entries must be non-empty UTF-8 keys with UTF-8 values")
		}
	}
	return nil
}
