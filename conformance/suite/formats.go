// SPDX-License-Identifier: Apache-2.0

package suite

import (
	"bufio"
	"compress/gzip"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math/big"
	"strings"

	"google.golang.org/protobuf/proto"

	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
)

const (
	LabelInboxSeal   = "inbox-seal"
	LabelDeviceStore = "device-store"
	LabelLogRedact   = "log-redact"

	sealVersion   = 0x01
	keyIDSize     = 4
	nonceSize     = 12
	minSealedSize = 1 + keyIDSize + nonceSize + 16
	maxRecordSize = 4 << 20
)

var (
	errSealed      = errors.New("sealed value does not open")
	errHistoryBlob = errors.New("cb-history-v1 blob is malformed")
)

func Subkey(master []byte, label string) []byte {
	k, err := hkdf.Key(sha256.New, master, nil, "commsbroker/v1/"+label, 32)
	if err != nil {
		panic(err)
	}
	return k
}

func KeyID(master []byte) []byte {
	k, err := hkdf.Key(sha256.New, master, nil, "commsbroker/v1/key-id", 32)
	if err != nil {
		panic(err)
	}
	return k[:keyIDSize]
}

func additionalData(label, tenant, account string) []byte {
	return []byte(label + "\x00" + tenant + "\x00" + account)
}

func Open(master []byte, label, tenant, account string, sealed []byte) ([]byte, error) {
	if len(sealed) < minSealedSize || sealed[0] != sealVersion || !hmac.Equal(sealed[1:1+keyIDSize], KeyID(master)) {
		return nil, errSealed
	}
	block, err := aes.NewCipher(Subkey(master, label))
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	nonce := sealed[1+keyIDSize : 1+keyIDSize+nonceSize]
	plain, err := gcm.Open(nil, nonce, sealed[1+keyIDSize+nonceSize:], additionalData(label, tenant, account))
	if err != nil {
		return nil, errSealed
	}
	return plain, nil
}

func sealWithNonce(master []byte, label, tenant, account string, nonce, plain []byte) []byte {
	block, err := aes.NewCipher(Subkey(master, label))
	if err != nil {
		panic(err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		panic(err)
	}
	out := append([]byte{sealVersion}, KeyID(master)...)
	out = append(out, nonce...)
	return gcm.Seal(out, nonce, plain, additionalData(label, tenant, account))
}

func HideDeviceKey(master []byte, bucket string, plainKey []byte) []byte {
	m := hmac.New(sha256.New, Subkey(master, LabelDeviceStore))
	m.Write([]byte(bucket))
	m.Write([]byte{0})
	m.Write(plainKey)
	return m.Sum(nil)
}

func sendHash(sendID string) []byte {
	h := sha256.Sum256([]byte("commsbroker/send-id/v1\x00" + sendID))
	return h[:]
}

func WireID(channel runnerv1.Channel, sendID string) string {
	h := sendHash(sendID)
	switch channel {
	case runnerv1.Channel_CHANNEL_WA:
		return "3EB0" + strings.ToUpper(hex.EncodeToString(h))[:18]
	case runnerv1.Channel_CHANNEL_GM:
		d := new(big.Int).SetBytes(h).String()
		if len(d) < 12 {
			d = strings.Repeat("0", 12-len(d)) + d
		}
		return "tmp_" + d[:12]
	}
	panic(fmt.Sprintf("no wire id for channel %v", channel))
}

func RunnerToken(cellSecret []byte, accountID string) string {
	m := hmac.New(sha256.New, cellSecret)
	m.Write([]byte("commsbroker/runner-token/v1\x00" + accountID))
	return hex.EncodeToString(m.Sum(nil))
}

func OpenEnvelope(master []byte, tenant, account string, sealed []byte) (*runnerv1.InboxEnvelope, error) {
	plain, err := Open(master, LabelInboxSeal, tenant, account, sealed)
	if err != nil {
		return nil, err
	}
	env := &runnerv1.InboxEnvelope{}
	if err := proto.Unmarshal(plain, env); err != nil {
		return nil, fmt.Errorf("inbox envelope does not decode: %w", err)
	}
	return env, nil
}

func ReadHistory(r io.Reader) ([]*runnerv1.HistoryRecord, error) {
	zr, err := gzip.NewReader(r)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errHistoryBlob, err)
	}
	defer func() { _ = zr.Close() }()
	br := bufio.NewReader(zr)
	var out []*runnerv1.HistoryRecord
	for {
		n, err := binary.ReadUvarint(br)
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return nil, fmt.Errorf("%w: length: %w", errHistoryBlob, err)
		}
		if n > maxRecordSize {
			return nil, fmt.Errorf("%w: record of %d bytes", errHistoryBlob, n)
		}
		b := make([]byte, n)
		if _, err := io.ReadFull(br, b); err != nil {
			return nil, fmt.Errorf("%w: record: %w", errHistoryBlob, err)
		}
		rec := &runnerv1.HistoryRecord{}
		if err := proto.Unmarshal(b, rec); err != nil {
			return nil, fmt.Errorf("%w: record: %w", errHistoryBlob, err)
		}
		out = append(out, rec)
	}
}
