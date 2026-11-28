package archtest

import (
	"regexp"
	"slices"
	"sort"
	"strings"

	"golang.org/x/tools/go/packages"
)

type Layers struct {
	Groups map[string][]string
	Wiring []string
}

func (l Layers) group(path string) string {
	for name, roots := range l.Groups {
		for _, root := range roots {
			if within(path, root) {
				return name
			}
		}
	}
	return ""
}

func CheckLayers(pkgs []*packages.Package, l Layers) []Violation {
	var out []Violation
	for _, p := range pkgs {
		path := basePath(p)
		if slices.ContainsFunc(l.Wiring, func(root string) bool { return within(path, root) }) {
			continue
		}
		touched := map[string]bool{}
		if g := l.group(path); g != "" {
			touched[g] = true
		}
		for imp := range p.Imports {
			if g := l.group(imp); g != "" {
				touched[g] = true
			}
		}
		if len(touched) > 1 {
			names := make([]string, 0, len(touched))
			for g := range touched {
				names = append(names, g)
			}
			sort.Strings(names)
			out = append(out, Violation{Rule: "layers", Package: p.PkgPath, Detail: "touches " + strings.Join(names, ", ")})
		}
	}
	return sorted(dedupe(out))
}

func LinkedModules(pkgs []*packages.Package, main string) []string {
	seen := map[string]bool{}
	packages.Visit(pkgs, nil, func(p *packages.Package) {
		if p.Module != nil && p.Module.Path != main {
			seen[p.Module.Path] = true
		}
	})
	out := make([]string, 0, len(seen))
	for m := range seen {
		out = append(out, m)
	}
	sort.Strings(out)
	return out
}

func CheckNotice(modules []string, notice string) []Violation {
	var out []Violation
	for _, m := range modules {
		if !regexp.MustCompile(`(^|[\s(])` + regexp.QuoteMeta(m) + `([\s,)]|$)`).MatchString(notice) {
			out = append(out, Violation{Rule: "notice", Package: m, Detail: "is linked into the binary but not listed in NOTICE"})
		}
	}
	return out
}

var (
	usesLine    = regexp.MustCompile(`(?m)^\s*-?\s*uses:\s*(\S+)`)
	pinnedUses  = regexp.MustCompile(`^[A-Za-z0-9_.-]+/[A-Za-z0-9_./-]+@[0-9a-f]{40}$`)
	topLevelKey = regexp.MustCompile(`(?m)^([a-z_-]+):`)
)

func CheckWorkflow(name, text string) []Violation {
	var out []Violation
	bad := func(detail string) { out = append(out, Violation{Rule: "workflow", Package: name, Detail: detail}) }
	for _, m := range usesLine.FindAllStringSubmatch(text, -1) {
		if !strings.HasPrefix(m[1], "./") && !pinnedUses.MatchString(m[1]) {
			bad("action " + m[1] + " is not pinned by commit SHA")
		}
	}
	top := map[string]bool{}
	for _, m := range topLevelKey.FindAllStringSubmatch(text, -1) {
		top[m[1]] = true
	}
	if !top["permissions"] || !regexp.MustCompile(`(?m)^permissions:\s*\n\s+contents:\s*read\s*$`).MatchString(text) {
		bad("the top-level permissions are not contents: read")
	}
	if regexp.MustCompile(`:\s*write\b|write-all`).MatchString(text) {
		bad("a job asks for a write permission")
	}
	if !top["concurrency"] || !strings.Contains(text, "cancel-in-progress: true") {
		bad("superseded runs are not cancelled")
	}
	return out
}
