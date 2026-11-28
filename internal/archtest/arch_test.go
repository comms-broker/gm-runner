package archtest

import (
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"

	"golang.org/x/tools/go/packages"
)

const module = "github.com/comms-broker/gm-runner"

var moduleRules = Rules{Adapter: module + "/internal/gm", Fake: module + "/internal/fake"}

func root(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("cannot locate the test file")
	}
	return filepath.Join(filepath.Dir(file), "..", "..")
}

var (
	loadOnce            sync.Once
	withTests, buildPkg []*packages.Package
	loadErr             error
)

func modulePackages(t *testing.T) ([]*packages.Package, []*packages.Package) {
	t.Helper()
	loadOnce.Do(func() {
		dir := root(t)
		withTests, loadErr = Load(dir, true, "./...")
		if loadErr == nil {
			buildPkg, loadErr = Load(dir, false, "./...")
		}
	})
	if loadErr != nil {
		t.Fatalf("loading the module: %v", loadErr)
	}
	return withTests, buildPkg
}

func report(t *testing.T, v []Violation) {
	t.Helper()
	for _, x := range v {
		t.Error(x.String())
	}
}

func TestOnlyTheAdapterImportsTheProtocolLibrary(t *testing.T) {
	all, _ := modulePackages(t)
	report(t, CheckProtocolImports(all, moduleRules))
	found := false
	for _, p := range all {
		if p.PkgPath == moduleRules.Adapter {
			_, found = p.Imports[LibgmPath]
		}
	}
	if !found {
		t.Fatal("the adapter does not import libgm, so the rule checks nothing")
	}
}

func TestOnlyReviewedClientMethodsAreCalled(t *testing.T) {
	all, _ := modulePackages(t)
	report(t, CheckClientMethods(all))
}

func TestBuildIsMatrixFree(t *testing.T) {
	_, build := modulePackages(t)
	linked := LinkedPackages(build)
	report(t, CheckLinked(linked))
	if !slices.Contains(linked, LibgmPath) {
		t.Fatal("libgm is not linked, so the rule checks nothing")
	}
	var util []string
	for _, p := range linked {
		if within(p, UtilModule) {
			util = append(util, p)
		}
	}
	if !slices.Equal(util, AllowedUtilPackages) {
		t.Fatalf("linked utility packages %v differ from the reviewed list %v; pin the list to exactly what libgm links", util, AllowedUtilPackages)
	}
}

func TestFakeStaysOffline(t *testing.T) {
	all, _ := modulePackages(t)
	report(t, CheckFake(all, moduleRules))
}

func fixtures(t *testing.T) []*packages.Package {
	t.Helper()
	pkgs, err := Load(root(t), false, "./internal/archtest/testdata/fixture/...")
	if err != nil {
		t.Fatalf("loading fixtures: %v", err)
	}
	return pkgs
}

const fixture = module + "/internal/archtest/testdata/fixture"

var fixtureRules = Rules{Adapter: fixture + "/gm", Fake: fixture + "/fake"}

func details(v []Violation) []string {
	var out []string
	for _, x := range v {
		out = append(out, x.String())
	}
	return out
}

func requireViolations(t *testing.T, got []Violation, want ...string) {
	t.Helper()
	all := strings.Join(details(got), "\n")
	for _, w := range want {
		if !strings.Contains(all, w) {
			t.Errorf("no violation mentions %q; got:\n%s", w, all)
		}
	}
}

func TestSelfProtocolImportRuleFails(t *testing.T) {
	got := CheckProtocolImports(fixtures(t), fixtureRules)
	requireViolations(t, got, "fixture/other: imports "+LibgmPath+"/gmproto", "fixture/fake: imports "+LibgmPath)
	for _, v := range got {
		if strings.Contains(v.Package, "fixture/gm") || strings.Contains(v.Package, "fixture/clean") {
			t.Errorf("the adapter or a clean package was flagged: %s", v)
		}
	}
}

func TestSelfClientMethodRuleFails(t *testing.T) {
	got := CheckClientMethods(fixtures(t))
	requireViolations(t, got, "(*libgm.Client).MarkRead", "(*libgm.Client).SetTyping", "(*libgm.Client).UpdateSettings", "(*libgm.Client).SendReaction", "(*libgm.Client).IsLoggedIn", "(*libgm.Client).DeleteConversation")
	for _, v := range got {
		for _, ok := range []string{".Connect ", ".Disconnect ", ".SetEventHandler "} {
			if strings.Contains(v.Detail, ok) {
				t.Errorf("an allowed method was flagged: %s", v)
			}
		}
	}
	if len(got) != 6 {
		t.Errorf("got %d violations, want 6:\n%s", len(got), strings.Join(details(got), "\n"))
	}
}

func TestSelfLinkRuleFails(t *testing.T) {
	got := CheckLinked(LinkedPackages(fixtures(t)))
	requireViolations(t, got, "go.mau.fi/util/jsontime")
	synthetic := CheckLinked([]string{
		"maunium.net/go/mautrix",
		"maunium.net/go/mautrix/bridgev2",
		ConnectorPath,
		ProtocolModule + "/pkg/connector/gmdb",
		ProtocolModule + "/cmd/mautrix-gmessages",
		LibgmPath,
		LibgmPath + "/gmproto",
		"go.mau.fi/util/exhttp",
		"go.mau.fi/util/dbutil",
		"go.mau.fi/utility/other",
	})
	requireViolations(t, synthetic, "maunium.net/go/mautrix:", "maunium.net/go/mautrix/bridgev2", ConnectorPath+":", "connector/gmdb", "cmd/mautrix-gmessages", "go.mau.fi/util/dbutil")
	for _, v := range synthetic {
		for _, ok := range []string{LibgmPath + ":", "gmproto", "exhttp", "utility/other"} {
			if strings.Contains(v.String(), ok) {
				t.Errorf("an allowed package was flagged: %s", v)
			}
		}
	}
}

func TestSelfFakeRuleFails(t *testing.T) {
	got := CheckFake(fixtures(t), fixtureRules)
	requireViolations(t, got, "fixture/fake: imports net/http", "fixture/fake: imports "+LibgmPath, "fixture/fake: links "+LibgmPath)
	for _, v := range got {
		if !strings.Contains(v.Package, "fixture/fake") {
			t.Errorf("a package other than the fake was flagged: %s", v)
		}
	}
}

func TestSelfCleanFixtureIsClean(t *testing.T) {
	var clean []*packages.Package
	for _, p := range fixtures(t) {
		if strings.HasSuffix(p.PkgPath, "/clean") {
			clean = append(clean, p)
		}
	}
	if len(clean) != 1 {
		t.Fatal("the clean fixture did not load")
	}
	if v := append(append(CheckProtocolImports(clean, fixtureRules), CheckClientMethods(clean)...), CheckLinked(LinkedPackages(clean))...); len(v) != 0 {
		t.Fatalf("the clean fixture has violations: %v", details(v))
	}
}

func TestBasePath(t *testing.T) {
	for in, want := range map[string]string{
		"a/b":                 "a/b",
		"a/b_test":            "a/b",
		"a/b [a/b.test]":      "a/b",
		"a/b_test [a/b.test]": "a/b",
	} {
		if got := basePath(&packages.Package{PkgPath: in}); got != want {
			t.Fatalf("basePath(%q) = %q", in, got)
		}
	}
}

var moduleLayers = Layers{
	Groups: map[string][]string{
		"engine adapters": {module + "/internal/gm", module + "/internal/fake"},
		"store":           {module + "/internal/store"},
		"transports":      {module + "/internal/transport"},
		"rpc":             {module + "/internal/rpc", module + "/internal/events", module + "/internal/httpd"},
	},
	Wiring: []string{module + "/internal/app", module + "/cmd/gm-runner"},
}

func TestLayersStayIndependent(t *testing.T) {
	_, build := modulePackages(t)
	report(t, CheckLayers(build, moduleLayers))
	wiring := false
	for _, p := range build {
		if p.PkgPath == module+"/internal/app" {
			wiring = len(CheckLayers([]*packages.Package{p}, Layers{Groups: moduleLayers.Groups})) == 1
		}
	}
	if !wiring {
		t.Fatal("internal/app does not touch several layers, so the rule checks nothing")
	}
}

func TestSelfLayerRuleFails(t *testing.T) {
	pkg := func(path string, imports ...string) *packages.Package {
		p := &packages.Package{PkgPath: path, Imports: map[string]*packages.Package{}}
		for _, i := range imports {
			p.Imports[i] = &packages.Package{PkgPath: i}
		}
		return p
	}
	l := Layers{Groups: map[string][]string{"a": {"x/a"}, "b": {"x/b"}, "c": {"x/c"}}, Wiring: []string{"x/wire"}}
	got := CheckLayers([]*packages.Package{
		pkg("x/a/inner", "x/a", "x/plain"),
		pkg("x/a", "x/b"),
		pkg("x/plain", "x/b", "x/c"),
		pkg("x/plain2", "x/c"),
		pkg("x/wire", "x/a", "x/b", "x/c"),
	}, l)
	requireViolations(t, got, "x/a: touches a, b", "x/plain: touches b, c")
	if len(got) != 2 {
		t.Fatalf("violations %v", details(got))
	}
}

func TestNoticeNamesEveryLinkedModule(t *testing.T) {
	pkgs, err := Load(root(t), false, "./cmd/gm-runner")
	if err != nil {
		t.Fatal(err)
	}
	modules := LinkedModules(pkgs, module)
	if !slices.Contains(modules, ProtocolModule) || len(modules) < 10 {
		t.Fatalf("linked modules %v", modules)
	}
	notice, err := os.ReadFile(filepath.Join(root(t), "NOTICE"))
	if err != nil {
		t.Fatal(err)
	}
	report(t, CheckNotice(modules, string(notice)))
}

func TestSelfNoticeRuleFails(t *testing.T) {
	got := CheckNotice([]string{"example.com/listed", "example.com/missing", "example.com/list"}, "example.com/listed (v1), MIT\n")
	requireViolations(t, got, "example.com/missing", "example.com/list:")
	if len(got) != 2 {
		t.Fatalf("violations %v", details(got))
	}
}

func TestWorkflowBasics(t *testing.T) {
	name := filepath.Join(".github", "workflows", "ci.yml")
	text, err := os.ReadFile(filepath.Join(root(t), name))
	if err != nil {
		t.Fatal(err)
	}
	report(t, CheckWorkflow(name, string(text)))
	if !strings.Contains(string(text), "uses: ") {
		t.Fatal("the workflow uses no action, so the pin rule checks nothing")
	}
}

func TestSelfWorkflowRuleFails(t *testing.T) {
	bad := "on: push\npermissions: write-all\njobs:\n  a:\n    steps:\n      - uses: actions/checkout@v7\n      - uses: actions/setup-go@d8cbb8045d7f43706b9177cceb36c1f91a6644d5\n"
	got := CheckWorkflow("bad.yml", bad)
	requireViolations(t, got, "actions/checkout@v7 is not pinned", "permissions are not contents: read", "write permission", "not cancelled")
	if len(got) != 4 {
		t.Fatalf("violations %v", details(got))
	}
}
