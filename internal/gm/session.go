// Package gm is the only package that imports libgm: it implements engine.Client over a libgm session paired to one Android phone.
package gm

import (
	"encoding/json"
	"errors"
	"slices"

	"go.mau.fi/mautrix-gmessages/pkg/libgm"

	"github.com/comms-broker/gm-runner/internal/engine"
)

const (
	sessionVersion = 1
	maxNumbers     = 8
)

var ErrBadSession = errors.New("gm: unreadable session material")

type sessionBlob struct {
	Version int             `json:"v"`
	Auth    *libgm.AuthData `json:"auth"`
	Numbers []string        `json:"numbers,omitempty"`
}

func encodeSession(auth *libgm.AuthData, numbers []string) ([]byte, error) {
	if auth == nil {
		return nil, nil
	}
	return json.Marshal(sessionBlob{Version: sessionVersion, Auth: auth, Numbers: numbers})
}

func decodeSession(b []byte) (*libgm.AuthData, []string, error) {
	var blob sessionBlob
	if err := json.Unmarshal(b, &blob); err != nil || blob.Version != sessionVersion || blob.Auth == nil {
		return nil, nil, ErrBadSession
	}
	if blob.Auth.Browser == nil || blob.Auth.Mobile == nil || len(blob.Auth.TachyonAuthToken) == 0 || blob.Auth.RequestCrypto == nil || blob.Auth.RefreshKey == nil {
		return nil, nil, ErrBadSession
	}
	numbers, ok := mergeNumbers(nil, blob.Numbers)
	if !ok && len(blob.Numbers) > 0 {
		return nil, nil, ErrBadSession
	}
	return blob.Auth, numbers, nil
}

func mergeNumbers(have, add []string) ([]string, bool) {
	out := slices.Clone(have)
	changed := false
	for _, n := range add {
		e164, ok := engine.NormalizeE164(n)
		if !ok || slices.Contains(out, e164) || len(out) >= maxNumbers {
			continue
		}
		out = append(out, e164)
		changed = true
	}
	return out, changed
}
