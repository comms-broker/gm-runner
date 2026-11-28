package app

import (
	"errors"
	"fmt"
	"testing"

	"github.com/comms-broker/gm-runner/internal/fake"
)

func TestMediaCorruptCoversBothEngines(t *testing.T) {
	for _, tt := range []struct {
		err  error
		want bool
	}{
		{fmt.Errorf("read: %w", fake.ErrCorruptMedia), true},
		{errors.New("libgm: failed to decrypt chunk 3"), true},
		{fake.ErrMediaUnavailable, false},
		{fake.ErrUnknownMedia, false},
		{nil, false},
	} {
		if got := mediaCorrupt(tt.err); got != tt.want {
			t.Errorf("mediaCorrupt(%v) = %v, want %v", tt.err, got, tt.want)
		}
	}
}
