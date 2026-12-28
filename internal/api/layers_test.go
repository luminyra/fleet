package api_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

const modulePrefix = "github.com/luminyra/fleet/"

// TestLayers enforces Fleet's 4-layer DDD + CQS architectural boundaries:
//   - internal/domain/* is pure Go: no application, adapter, port, runtime,
//     SQL, cask, net/http, wake, ward, atoll, writ, or os imports.
//   - internal/application/* points inward only: no adapter, port, api,
//     manager, cluster, jobs, SQL, cask, pgx, or net/http imports.
//   - internal/port/* depends only on domain and application, never adapters,
//     manager, cluster, jobs, SQL, cask, or pgx.
//   - internal/adapter/* never imports internal/port/* or internal/api.
//   - Zero writ.Query or writ.NewQuery usage anywhere in the codebase.
func TestLayers(t *testing.T) {
	internalDeps, allDeps := parseImports(t, "../..")

	layerRules := []struct{ from, to string }{
		{"internal/domain/", "internal/application/"},
		{"internal/domain/", "internal/adapter/"},
		{"internal/domain/", "internal/port/"},
		{"internal/domain/", "internal/api/"},
		{"internal/domain/", "internal/manager/"},
		{"internal/domain/", "internal/cluster/"},
		{"internal/domain/", "internal/jobs/"},
		{"internal/domain/", "internal/core/"},
		{"internal/domain/", "internal/runner/"},
		{"internal/domain/", "internal/sandbox/"},
		{"internal/domain/", "internal/berth/"},
		{"internal/domain/", "internal/hosted/"},
		{"internal/domain/", "internal/identity/"},

		{"internal/application/", "internal/adapter/"},
		{"internal/application/", "internal/port/"},
		{"internal/application/", "internal/api/"},
		{"internal/application/", "internal/manager/"},
		{"internal/application/", "internal/cluster/"},
		{"internal/application/", "internal/jobs/"},

		{"internal/port/", "internal/adapter/"},
		{"internal/port/", "internal/manager/"},
		{"internal/port/", "internal/cluster/"},
		{"internal/port/", "internal/jobs/"},

		{"internal/adapter/", "internal/port/"},
		{"internal/adapter/", "internal/api/"},
	}

	forbiddenExternal := []struct{ from, depPrefix string }{
		{"internal/domain/", "database/sql"},
		{"internal/domain/", "net/http"},
		{"internal/domain/", "os"},
		{"internal/domain/", "github.com/jackc/pgx"},
		{"internal/domain/", "github.com/luminyra/cask"},
		{"internal/domain/", "github.com/luminyra/wake"},
		{"internal/domain/", "github.com/luminyra/ward"},
		{"internal/domain/", "github.com/luminyra/atoll"},
		{"internal/domain/", "github.com/luminyra/writ"},

		{"internal/application/", "database/sql"},
		{"internal/application/", "net/http"},
		{"internal/application/", "github.com/jackc/pgx"},
		{"internal/application/", "github.com/luminyra/cask"},

		{"internal/port/", "database/sql"},
		{"internal/port/", "github.com/jackc/pgx"},
		{"internal/port/", "github.com/luminyra/cask"},
	}

	checked := 0
	for _, pkg := range slices.Sorted(func(yield func(string) bool) {
		for p := range internalDeps {
			if !yield(p) {
				return
			}
		}
	}) {
		for _, r := range layerRules {
			if !strings.HasPrefix(pkg+"/", r.from) {
				continue
			}
			checked++
			if path, ok := reaches(internalDeps, pkg, r.to); ok {
				t.Errorf("%s depends on %s: %s", pkg, r.to, strings.Join(path, " -> "))
			}
		}
		for _, r := range forbiddenExternal {
			if !strings.HasPrefix(pkg+"/", r.from) {
				continue
			}
			for _, dep := range allDeps[pkg] {
				if dep == r.depPrefix || strings.HasPrefix(dep, r.depPrefix+"/") {
					t.Errorf("%s must not import %s", pkg, dep)
				}
			}
		}
	}
	if checked == 0 {
		t.Fatal("no packages checked; module root not found")
	}

	assertNoWritQuery(t, "../..")
}

func assertNoWritQuery(t *testing.T, root string) {
	t.Helper()
	fset := token.NewFileSet()
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if name := d.Name(); path != root && (strings.HasPrefix(name, ".") || name == "testdata" || name == "node_modules") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		f, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return err
		}
		writAliases := map[string]bool{}
		for _, spec := range f.Imports {
			p, err := strconv.Unquote(spec.Path.Value)
			if err != nil || p != "github.com/luminyra/writ" {
				continue
			}
			if spec.Name != nil {
				writAliases[spec.Name.Name] = true
			} else {
				writAliases["writ"] = true
			}
		}
		if len(writAliases) == 0 {
			return nil
		}
		ast.Inspect(f, func(n ast.Node) bool {
			sel, ok := n.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			ident, ok := sel.X.(*ast.Ident)
			if !ok || !writAliases[ident.Name] {
				return true
			}
			if sel.Sel.Name == "Query" || sel.Sel.Name == "NewQuery" || sel.Sel.Name == "QueryKind" {
				pos := fset.Position(sel.Pos())
				t.Errorf("%s:%d uses forbidden %s.%s (reads must be direct Queries methods)", path, pos.Line, ident.Name, sel.Sel.Name)
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func parseImports(t *testing.T, root string) (internalDeps, allDeps map[string][]string) {
	t.Helper()
	internalDeps = map[string][]string{}
	allDeps = map[string][]string{}
	fset := token.NewFileSet()
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if name := d.Name(); path != root && (strings.HasPrefix(name, ".") || name == "testdata" || name == "node_modules") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		f, err := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, filepath.Dir(path))
		if err != nil {
			return err
		}
		pkg := filepath.ToSlash(rel)
		if _, ok := internalDeps[pkg]; !ok {
			internalDeps[pkg] = nil
		}
		for _, spec := range f.Imports {
			p, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				return err
			}
			if !slices.Contains(allDeps[pkg], p) {
				allDeps[pkg] = append(allDeps[pkg], p)
			}
			if dep, ok := strings.CutPrefix(p, modulePrefix); ok && !slices.Contains(internalDeps[pkg], dep) {
				internalDeps[pkg] = append(internalDeps[pkg], dep)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return internalDeps, allDeps
}

func reaches(imports map[string][]string, pkg, prefix string) ([]string, bool) {
	seen := map[string]bool{pkg: true}
	var walk func(p string, path []string) ([]string, bool)
	walk = func(p string, path []string) ([]string, bool) {
		for _, dep := range imports[p] {
			next := append(slices.Clip(path), dep)
			if strings.HasPrefix(dep+"/", prefix) {
				return next, true
			}
			if seen[dep] {
				continue
			}
			seen[dep] = true
			if found, ok := walk(dep, next); ok {
				return found, true
			}
		}
		return nil, false
	}
	return walk(pkg, []string{pkg})
}
