package conformance

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

var (
	manifestSum    = regexp.MustCompile(`^([0-9a-f]{64})  ((?:suite|awstest)/\S+)$`)
	manifestCommit = regexp.MustCompile(`^commit [0-9a-f]{40}$`)
	mirroredDirs   = []string{"suite", "awstest"}
)

func readManifest(t *testing.T, dir string) (map[string]string, []string) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dir, "MIRROR"))
	if err != nil {
		t.Fatalf("read the mirror manifest: %v", err)
	}
	sums := map[string]string{}
	var header []string
	sc := bufio.NewScanner(bytes.NewReader(raw))
	for sc.Scan() {
		line := sc.Text()
		if m := manifestSum.FindStringSubmatch(line); m != nil {
			sums[m[2]] = m[1]
			continue
		}
		header = append(header, line)
	}
	return sums, header
}

func mirroredFiles(t *testing.T, dir string) []string {
	t.Helper()
	var files []string
	for _, d := range mirroredDirs {
		err := filepath.WalkDir(filepath.Join(dir, d), func(path string, e fs.DirEntry, err error) error {
			if err != nil || e.IsDir() {
				return err
			}
			rel, err := filepath.Rel(dir, path)
			files = append(files, filepath.ToSlash(rel))
			return err
		})
		if err != nil {
			t.Fatalf("list conformance/%s: %v", d, err)
		}
	}
	slices.Sort(files)
	return files
}

func checkMirror(t *testing.T, dir string) []string {
	t.Helper()
	sums, header := readManifest(t, dir)
	var problems []string
	if len(header) != 2 || header[0] != "source github.com/comms-broker/comms.broker/runners/wa/conformance" || !manifestCommit.MatchString(header[1]) {
		problems = append(problems, "the manifest does not start with the source path and the source commit: "+strings.Join(header, " | "))
	}
	files := mirroredFiles(t, dir)
	for _, f := range files {
		want, ok := sums[f]
		if !ok {
			problems = append(problems, f+" is not listed in the manifest")
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, f))
		if err != nil {
			t.Fatal(err)
		}
		if sum := sha256.Sum256(data); hex.EncodeToString(sum[:]) != want {
			problems = append(problems, f+" differs from its manifest checksum")
		}
	}
	for f := range sums {
		if !slices.Contains(files, f) {
			problems = append(problems, f+" is listed in the manifest but missing")
		}
	}
	slices.Sort(problems)
	return problems
}

func TestMirrorMatchesItsManifest(t *testing.T) {
	sums, _ := readManifest(t, ".")
	if len(sums) < 10 {
		t.Fatalf("the manifest lists %d files, so the check covers nothing", len(sums))
	}
	for _, p := range checkMirror(t, ".") {
		t.Errorf("%s; resync with hack/sync-conformance.sh instead of editing the mirror", p)
	}
}

func run(t *testing.T, dir string, name string, args ...string) (string, error) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), name, args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_SYSTEM=/dev/null", "GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@example.com", "GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@example.com")
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func write(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestSyncScriptRewritesOnlyTheImportPathAndRefusesLocalEdits(t *testing.T) {
	script, err := os.ReadFile(filepath.Join("..", "hack", "sync-conformance.sh"))
	if err != nil {
		t.Fatal(err)
	}
	src, dst := t.TempDir(), t.TempDir()
	const old = "github.com/comms-broker/comms.broker/runners/wa/"
	suiteGo := "package suite\n\nimport _ \"" + old + "internal/gen/x\"\n\nconst s = \"github.com/comms-broker/comms.broker/core/\"\n"
	write(t, filepath.Join(src, "runners/wa/conformance/suite/suite.go"), suiteGo)
	write(t, filepath.Join(src, "runners/wa/conformance/suite/schema/f.sql"), "-- "+old+"\n")
	write(t, filepath.Join(src, "runners/wa/conformance/awstest/a.go"), "package awstest\n")
	write(t, filepath.Join(src, "runners/wa/conformance/profile_wa_test.go"), "package conformance\n")
	for _, args := range [][]string{{"init", "-q"}, {"add", "."}, {"commit", "-q", "-m", "x"}} {
		if out, err := run(t, src, "git", args...); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	write(t, filepath.Join(dst, "hack/sync-conformance.sh"), string(script))
	profile := filepath.Join(dst, "conformance/profile_gm_test.go")
	write(t, profile, "package conformance // profile\n")
	sync := func() (string, error) { return run(t, dst, "sh", "hack/sync-conformance.sh", src) }

	if out, err := sync(); err != nil {
		t.Fatalf("first sync: %v\n%s", err, out)
	}
	mirror := filepath.Join(dst, "conformance")
	got, err := os.ReadFile(filepath.Join(mirror, "suite/suite.go"))
	if err != nil {
		t.Fatal(err)
	}
	if want := strings.ReplaceAll(suiteGo, old, "github.com/comms-broker/gm-runner/"); string(got) != want {
		t.Errorf("mirrored suite.go:\n%s\nwant:\n%s", got, want)
	}
	if p := checkMirror(t, mirror); len(p) != 0 {
		t.Errorf("a fresh mirror fails its own check: %v", p)
	}
	if _, err := os.Stat(filepath.Join(mirror, "profile_wa_test.go")); err == nil {
		t.Errorf("the WhatsApp profile was copied")
	}
	if out, err := sync(); err != nil {
		t.Fatalf("a sync over an unmodified mirror: %v\n%s", err, out)
	}

	write(t, filepath.Join(mirror, "suite/suite.go"), string(got)+"// edited\n")
	if p := checkMirror(t, mirror); !slices.Equal(p, []string{"suite/suite.go differs from its manifest checksum"}) {
		t.Errorf("check of an edited mirror = %v", p)
	}
	if out, err := sync(); err == nil || !strings.Contains(out, "local modifications") {
		t.Errorf("a sync over an edited mirror: %v\n%s", err, out)
	}
	write(t, filepath.Join(mirror, "suite/suite.go"), string(got))
	write(t, filepath.Join(mirror, "awstest/extra.go"), "package awstest\n")
	if out, err := sync(); err == nil || !strings.Contains(out, "does not list") {
		t.Errorf("a sync over a mirror with an extra file: %v\n%s", err, out)
	}
	if err := os.Remove(filepath.Join(mirror, "awstest/extra.go")); err != nil {
		t.Fatal(err)
	}

	write(t, filepath.Join(src, "runners/wa/conformance/suite/suite.go"), suiteGo+"// uncommitted\n")
	if out, err := sync(); err == nil || !strings.Contains(out, "uncommitted") {
		t.Errorf("a sync from a dirty source: %v\n%s", err, out)
	}
	if b, err := os.ReadFile(profile); err != nil || string(b) != "package conformance // profile\n" {
		t.Errorf("the profile changed: %q, %v", b, err)
	}
}
