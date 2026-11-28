// SPDX-License-Identifier: Apache-2.0

package suite

import (
	"maps"
	"regexp"
	"slices"
	"time"

	"google.golang.org/grpc/codes"

	runnerv1 "github.com/comms-broker/gm-runner/internal/gen/commsbroker/runner/v1"
)

type Target struct {
	Binary string
	Image  string
}

type Capabilities struct {
	History                bool
	PhoneUnreachable       bool
	ReconnectsAfterRefusal bool
	QRRefresh              bool
}

type PairVariant struct {
	Method        runnerv1.PairMethod
	Cookies       map[string]string
	SecretEvent   string
	SecretPattern *regexp.Regexp
}

type Profile struct {
	Target     Target
	ProtoDir   string
	Migrations string

	Channel               runnerv1.Channel
	ChannelName           string
	Prefix                string
	PairMethod            runnerv1.PairMethod
	PairCookies           map[string]string
	SecretEvent           string
	SecretPattern         *regexp.Regexp
	UnsupportedPairMethod runnerv1.PairMethod
	OtherPairMethods      []PairVariant
	ExpectedNumber        string
	WrongNumber           string
	Identity              string
	Engine                string
	License               string
	SourceURL             string
	Capabilities          Capabilities

	SendChat       string
	Self           string
	StopReasons    []runnerv1.DisconnectReason
	HistoryRequest *runnerv1.RequestHistoryRequest
	Sensitive      []string

	Script       func(Plan) Scenario
	SameEnvelope func(got, want *runnerv1.InboxEnvelope) bool
}

func (p Profile) pairRequest(method runnerv1.PairMethod, number string) (*runnerv1.PairRequest, []string) {
	req := &runnerv1.PairRequest{Method: method, ExpectedNumber: number}
	if method != runnerv1.PairMethod_PAIR_METHOD_GOOGLE_ACCOUNT {
		return req, nil
	}
	req.GoogleCookies = p.PairCookies
	return req, slices.Collect(maps.Values(p.PairCookies))
}

type Plan struct {
	Pair            PairPlan
	ConnectFailures int
	Send            *SendPlan
	Interval        time.Duration
	Steps           []Step
}

type PairPlan struct {
	Delay       time.Duration
	OtherNumber bool
	Refreshes   int
}

type SendPlan struct {
	Outcome runnerv1.SendOutcome
	Code    int32
	Delay   time.Duration
}

type Step struct {
	Messages         int
	Changes          bool
	IdentityLink     bool
	Media            bool
	MediaFailures    bool
	History          bool
	Wait             time.Duration
	Disconnect       bool
	Stop             runnerv1.DisconnectReason
	PhoneUnreachable time.Duration
}

type Scenario struct {
	Script    []byte
	Inbox     []*runnerv1.InboxEnvelope
	Marks     []int
	History   []*runnerv1.HistoryRecord
	SyncType  string
	Fetches   map[string]codes.Code
	Sensitive []string
}
