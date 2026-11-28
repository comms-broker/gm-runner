package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/comms-broker/gm-runner/internal/config"
)

func envTable() string {
	var b strings.Builder
	b.WriteString("| Variable | Required | Default | Meaning |\n| --- | --- | --- | --- |\n")
	for _, v := range config.Describe() {
		required, def := "no", v.Default
		if v.Required {
			required, def = "yes", ""
		}
		fmt.Fprintf(&b, "| `%s` | %s | %s | %s |\n", v.Name, required, def, v.Meaning)
	}
	return b.String()
}

func readmeTable(readme string) string {
	_, section, ok := strings.Cut(readme, "\n## Environment\n")
	if !ok {
		return ""
	}
	var b strings.Builder
	for _, line := range strings.Split(section, "\n") {
		if strings.HasPrefix(line, "## ") {
			break
		}
		if strings.HasPrefix(line, "|") {
			b.WriteString(line + "\n")
		}
	}
	return b.String()
}

func TestReadmeEnvironmentTableMatchesDescribe(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "README.md"))
	if err != nil {
		t.Fatal(err)
	}
	if got, want := readmeTable(string(raw)), envTable(); got != want {
		t.Fatalf("the README environment table differs from config.Describe(); replace it with:\n\n%s", want)
	}
}
