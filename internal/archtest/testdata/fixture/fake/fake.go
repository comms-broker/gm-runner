package fake

import (
	"net/http"

	"go.mau.fi/mautrix-gmessages/pkg/libgm"
)

func Online(c *libgm.Client) (*http.Client, bool) { return http.DefaultClient, c.IsLoggedIn() }
