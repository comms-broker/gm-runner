// SPDX-License-Identifier: Apache-2.0

package suite

import (
	"testing"
)

type testCase struct {
	name string
	run  func(t *testing.T, w *world)
	when func(Profile) bool
}

var cases = []testCase{
	{name: "auth", run: testAuth},
	{name: "version", run: testVersion},
	{name: "starts unpaired", run: testStartsUnpaired},
	{name: "pair", run: testPair},
	{name: "pair rejects owner mismatch", run: testOwnerMismatch},
	{name: "pair refusals", run: testPairRefusals},
	{name: "pair by other methods", run: testPairOtherMethods, when: func(p Profile) bool { return len(p.OtherPairMethods) > 0 }},
	{name: "QR refresh", run: testQRRefresh, when: func(p Profile) bool { return p.Capabilities.QRRefresh }},
	{name: "ingest order", run: testIngestOrder},
	{name: "edit revoke", run: testEditRevoke},
	{name: "re-key", run: testRekey},
	{name: "backlog cap", run: testBacklogCap},
	{name: "send", run: testSend},
	{name: "send budget", run: testSendBudget},
	{name: "reconnect backoff", run: testReconnectBackoff},
	{name: "stops wait for reconnect", run: testStops},
	{name: "phone unreachable", run: testPhoneUnreachable, when: func(p Profile) bool { return p.Capabilities.PhoneUnreachable }},
	{name: "stateless restart", run: testStatelessRestart},
	{name: "restart budget guard", run: testRestartBudget},
	{name: "logout", run: testLogout},
	{name: "drain", run: testDrain},
	{name: "history", run: testHistory},
	{name: "media", run: testMedia},
	{name: "isolation", run: testIsolation},
	{name: "memory", run: testMemory},
	{name: "single writer", run: testSingleWriter},
	{name: "connection budget", run: testConnectionBudget},
	{name: "account checks", run: testAccountChecks},
}

func Run(t *testing.T, p Profile) {
	t.Run("byte formats", func(t *testing.T) {
		checkVectors(t, p.ProtoDir)
		checkFixtureCopy(t, p.ProtoDir)
	})
	w := newWorld(t, p)
	t.Run("cases", func(t *testing.T) {
		for _, c := range cases {
			if c.when != nil && !c.when(p) {
				t.Logf("%s: the profile does not have this capability", c.name)
				continue
			}
			t.Run(c.name, func(t *testing.T) {
				t.Parallel()
				c.run(t, w)
			})
		}
	})
}
