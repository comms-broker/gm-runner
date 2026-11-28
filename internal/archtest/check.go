// Package archtest holds the architecture rules of the module and the checker that enforces them over type-checked packages.
package archtest

import (
	"errors"
	"fmt"
	"go/ast"
	"go/types"
	"slices"
	"sort"
	"strings"

	"golang.org/x/tools/go/packages"
)

const (
	ProtocolModule = "go.mau.fi/mautrix-gmessages"
	LibgmPath      = ProtocolModule + "/pkg/libgm"
	ConnectorPath  = ProtocolModule + "/pkg/connector"
	MautrixModule  = "maunium.net/go/mautrix"
	UtilModule     = "go.mau.fi/util"
)

var AllowedClientMethods = []string{
	"Connect",
	"Disconnect",
	"DownloadMedia",
	"FetchConfig",
	"FinishGaiaPairing",
	"GetConversation",
	"RefreshPhoneRelay",
	"SendMessage",
	"SetEventHandler",
	"StartGaiaPairing",
	"StartLogin",
	"Unpair",
	"UnpairBugle",
}

var AllowedUtilPackages = []string{
	"go.mau.fi/util/exbytes",
	"go.mau.fi/util/exerrors",
	"go.mau.fi/util/exhttp",
	"go.mau.fi/util/exmaps",
	"go.mau.fi/util/exslices",
	"go.mau.fi/util/exsync",
	"go.mau.fi/util/pblite",
	"go.mau.fi/util/ptr",
	"go.mau.fi/util/random",
}

var fakeForbiddenImports = []string{"net", "net/http"}

type Rules struct {
	Adapter string
	Fake    string
}

type Violation struct {
	Rule    string
	Package string
	Detail  string
}

func (v Violation) String() string { return v.Rule + ": " + v.Package + ": " + v.Detail }

func Load(dir string, tests bool, patterns ...string) ([]*packages.Package, error) {
	cfg := &packages.Config{
		Mode:  packages.NeedName | packages.NeedImports | packages.NeedDeps | packages.NeedTypes | packages.NeedTypesInfo | packages.NeedSyntax | packages.NeedFiles | packages.NeedModule,
		Dir:   dir,
		Tests: tests,
	}
	pkgs, err := packages.Load(cfg, patterns...)
	if err != nil {
		return nil, err
	}
	var errs []error
	packages.Visit(pkgs, nil, func(p *packages.Package) {
		for _, e := range p.Errors {
			errs = append(errs, fmt.Errorf("%s: %s", p.PkgPath, e.Msg))
		}
	})
	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}
	return pkgs, nil
}

func within(path, root string) bool {
	return path == root || strings.HasPrefix(path, root+"/")
}

func isProtocolPackage(path string) bool { return within(path, LibgmPath) }

func basePath(p *packages.Package) string {
	path := p.PkgPath
	if i := strings.Index(path, " ["); i >= 0 {
		path = path[:i]
	}
	return strings.TrimSuffix(path, "_test")
}

func CheckProtocolImports(pkgs []*packages.Package, r Rules) []Violation {
	var out []Violation
	for _, p := range pkgs {
		if within(basePath(p), r.Adapter) || isProtocolPackage(p.PkgPath) {
			continue
		}
		for path := range p.Imports {
			if isProtocolPackage(path) || within(path, ProtocolModule) {
				out = append(out, Violation{Rule: "protocol-import", Package: p.PkgPath, Detail: "imports " + path + " outside " + r.Adapter})
			}
		}
	}
	return sorted(out)
}

func CheckClientMethods(pkgs []*packages.Package) []Violation {
	var out []Violation
	for _, p := range pkgs {
		if p.TypesInfo == nil {
			continue
		}
		for _, file := range p.Syntax {
			ast.Inspect(file, func(n ast.Node) bool {
				sel, ok := n.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				selection, ok := p.TypesInfo.Selections[sel]
				if !ok || (selection.Kind() != types.MethodVal && selection.Kind() != types.MethodExpr) {
					return true
				}
				fn, ok := selection.Obj().(*types.Func)
				if !ok || !isLibgmClient(fn.Signature().Recv().Type()) {
					return true
				}
				name := selection.Obj().Name()
				if !slices.Contains(AllowedClientMethods, name) {
					pos := p.Fset.Position(sel.Pos())
					out = append(out, Violation{Rule: "client-method", Package: p.PkgPath, Detail: fmt.Sprintf("calls (*libgm.Client).%s at %s:%d", name, shortFile(pos.Filename), pos.Line)})
				}
				return true
			})
		}
	}
	return sorted(out)
}

func shortFile(path string) string {
	if i := strings.LastIndex(path, "/internal/"); i >= 0 {
		return path[i+1:]
	}
	return path
}

func isLibgmClient(t types.Type) bool {
	if ptr, ok := t.(*types.Pointer); ok {
		t = ptr.Elem()
	}
	named, ok := t.(*types.Named)
	if !ok {
		return false
	}
	obj := named.Obj()
	return obj.Pkg() != nil && obj.Pkg().Path() == LibgmPath && obj.Name() == "Client"
}

func LinkedPackages(pkgs []*packages.Package) []string {
	seen := map[string]bool{}
	packages.Visit(pkgs, nil, func(p *packages.Package) { seen[p.PkgPath] = true })
	out := make([]string, 0, len(seen))
	for path := range seen {
		out = append(out, path)
	}
	sort.Strings(out)
	return out
}

func CheckLinked(linked []string) []Violation {
	var out []Violation
	for _, path := range linked {
		switch {
		case within(path, MautrixModule):
			out = append(out, Violation{Rule: "matrix-free", Package: path, Detail: "a Matrix bridge package is linked"})
		case within(path, ConnectorPath):
			out = append(out, Violation{Rule: "matrix-free", Package: path, Detail: "the mautrix-gmessages bridge connector is linked"})
		case within(path, ProtocolModule) && !within(path, LibgmPath):
			out = append(out, Violation{Rule: "matrix-free", Package: path, Detail: "a mautrix-gmessages package outside libgm is linked"})
		case within(path, UtilModule) && !slices.Contains(AllowedUtilPackages, path):
			out = append(out, Violation{Rule: "matrix-free", Package: path, Detail: "a mautrix utility package outside the reviewed list is linked"})
		}
	}
	return sorted(out)
}

func CheckFake(pkgs []*packages.Package, r Rules) []Violation {
	var out []Violation
	for _, p := range pkgs {
		if !within(basePath(p), r.Fake) {
			continue
		}
		for path := range p.Imports {
			if slices.Contains(fakeForbiddenImports, path) || isProtocolPackage(path) {
				out = append(out, Violation{Rule: "fake-offline", Package: p.PkgPath, Detail: "imports " + path})
			}
		}
		packages.Visit([]*packages.Package{p}, nil, func(dep *packages.Package) {
			if isProtocolPackage(dep.PkgPath) {
				out = append(out, Violation{Rule: "fake-offline", Package: p.PkgPath, Detail: "links " + dep.PkgPath})
			}
		})
	}
	return sorted(dedupe(out))
}

func dedupe(v []Violation) []Violation {
	seen := map[Violation]bool{}
	out := v[:0]
	for _, x := range v {
		if !seen[x] {
			seen[x] = true
			out = append(out, x)
		}
	}
	return out
}

func sorted(v []Violation) []Violation {
	sort.Slice(v, func(i, j int) bool { return v[i].String() < v[j].String() })
	return v
}
