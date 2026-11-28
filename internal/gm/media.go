package gm

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"go.mau.fi/mautrix-gmessages/pkg/libgm/events"
)

var ErrMediaGone = errors.New("gm: the attachment is no longer available")

func classifyMedia(body io.ReadCloser, err error) (io.ReadCloser, error) {
	if err == nil {
		return body, nil
	}
	if httpErr, ok := errors.AsType[events.HTTPError](err); ok && httpErr.Resp != nil {
		switch httpErr.Resp.StatusCode {
		case http.StatusNotFound, http.StatusGone:
			return nil, fmt.Errorf("%w: http %d", ErrMediaGone, httpErr.Resp.StatusCode)
		}
	}
	return nil, err
}

// MediaCorrupt matches libgm's chunk decryption failure, which it reports only as text.
func MediaCorrupt(err error) bool {
	return err != nil && strings.Contains(err.Error(), "failed to decrypt chunk")
}
