// Copyright 2026 comms.broker
// SPDX-License-Identifier: Apache-2.0

package awstest_test

import (
	"io/fs"
	"os"
	"strings"
	"testing"
)

const licenceHeader = "// Copyright 2026 comms.broker\n// SPDX-License-Identifier: Apache-2.0\n\n"

func TestEveryFileCarriesTheApacheHeader(t *testing.T) {
	dir := os.DirFS(".")
	files, err := fs.Glob(dir, "*.go")
	if err != nil || len(files) == 0 {
		t.Fatalf("glob = %v, %v", files, err)
	}
	for _, f := range files {
		data, err := fs.ReadFile(dir, f)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(string(data), licenceHeader) {
			t.Errorf("%s does not start with the Apache-2.0 header that ADR 2004 requires for the mirrored conformance code", f)
		}
	}
}
