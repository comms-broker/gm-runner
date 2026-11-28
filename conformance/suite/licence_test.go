// SPDX-License-Identifier: Apache-2.0

package suite

import (
	"io/fs"
	"os"
	"strings"
	"testing"
)

func TestEveryFileCarriesTheApacheLicence(t *testing.T) {
	dir := os.DirFS(".")
	for pattern, header := range map[string]string{"*.go": "// SPDX-License-Identifier: Apache-2.0\n", "schema/*.sql": "-- SPDX-License-Identifier: Apache-2.0\n"} {
		files, err := fs.Glob(dir, pattern)
		if err != nil || len(files) == 0 {
			t.Fatalf("glob %s = %v, %v", pattern, files, err)
		}
		for _, f := range files {
			data, err := fs.ReadFile(dir, f)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.HasPrefix(string(data), header) {
				t.Errorf("%s does not start with %q, which ADR 2004 requires for the mirrored suite", f, header)
			}
		}
	}
}
