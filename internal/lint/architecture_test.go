package lint

import (
	"errors"
	"fmt"
	"go/ast"
	"go/types"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"

	"golang.org/x/tools/go/packages"
)

const coreScope = "internal/core"

var allowedCoreImports = map[string]struct{}{
	"cmp":             {},
	"encoding/binary": {},
	"errors":          {},
	"fmt":             {},
	"hash/fnv":        {},
	"maps":            {},
	"math/bits":       {},
	"slices":          {},
	"sort":            {},
}

const importLoadMode = packages.NeedName |
	packages.NeedModule |
	packages.NeedFiles |
	packages.NeedCompiledGoFiles |
	packages.NeedImports

const typedLoadMode = packages.NeedName |
	packages.NeedModule |
	packages.NeedFiles |
	packages.NeedCompiledGoFiles |
	packages.NeedSyntax |
	packages.NeedTypes |
	packages.NeedTypesInfo

func TestCoreDirectImportsAreAllowlisted(t *testing.T) {
	root := repositoryRoot(t)
	packages := loadChecked(t, root, "./internal/core/...", coreScope, importLoadMode, false)
	violations := directImportViolations(packages, allowedCoreImports)
	if len(violations) != 0 {
		t.Fatalf("R1 direct-import policy failed:\n%s", strings.Join(violations, "\n"))
	}
}

func TestCoreDoesNotRangeOverMaps(t *testing.T) {
	root := repositoryRoot(t)
	packages := loadChecked(t, root, "./internal/core/...", coreScope, typedLoadMode, true)
	violations, err := mapRangeViolations(packages, root)
	if err != nil {
		t.Fatalf("R2 typed syntax load failed: %v", err)
	}
	if len(violations) != 0 {
		t.Fatalf("R2 map-range policy failed:\n%s", strings.Join(violations, "\n"))
	}
}

func TestDirectImportCheckRejectsFixture(t *testing.T) {
	root := repositoryRoot(t)
	const scope = "internal/lint/testdata/importban"
	packages := loadChecked(t, root, "./"+scope, scope, importLoadMode, false)
	violations := directImportViolations(packages, nil)
	want := packageRoot(packages, scope) + ": disallowed direct import time"
	if !slices.Contains(violations, want) {
		t.Fatalf("R1 did not reject fixture import; violations = %q", violations)
	}
}

func TestMapRangeCheckRejectsNamedMapFixture(t *testing.T) {
	root := repositoryRoot(t)
	const scope = "internal/lint/testdata/maprange"
	packages := loadChecked(t, root, "./"+scope, scope, typedLoadMode, true)
	violations, err := mapRangeViolations(packages, root)
	if err != nil {
		t.Fatalf("R2 fixture type load failed: %v", err)
	}
	if len(violations) != 1 || !strings.Contains(violations[0], "range over map") {
		t.Fatalf("R2 did not reject named map range; violations = %q", violations)
	}
}

func TestTypedLoadRejectsPackageErrors(t *testing.T) {
	root := repositoryRoot(t)
	const scope = "internal/lint/testdata/typeerror"
	_, err := loadPackages(root, "./"+scope, scope, typedLoadMode, true)
	if err == nil {
		t.Fatal("typed package load unexpectedly accepted a package with a type error")
	}
}

func repositoryRoot(t *testing.T) string {
	t.Helper()

	directory, err := os.Getwd()
	if err != nil {
		t.Fatalf("get working directory: %v", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(directory, "go.mod")); err == nil {
			return directory
		} else if !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("stat go.mod from %q: %v", directory, err)
		}

		parent := filepath.Dir(directory)
		if parent == directory {
			t.Fatal("could not find repository go.mod")
		}
		directory = parent
	}
}

func loadChecked(t *testing.T, root, pattern, scope string, mode packages.LoadMode, typed bool) []*packages.Package {
	t.Helper()

	loaded, err := loadPackages(root, pattern, scope, mode, typed)
	if err != nil {
		t.Fatal(err)
	}
	return loaded
}

func loadPackages(root, pattern, scope string, mode packages.LoadMode, typed bool) ([]*packages.Package, error) {
	loaded, err := packages.Load(&packages.Config{
		Dir:   root,
		Mode:  mode,
		Tests: false,
	}, pattern)

	var failures []string
	if err != nil {
		failures = append(failures, fmt.Sprintf("load %q: %v", pattern, err))
	}
	if len(loaded) == 0 {
		failures = append(failures, fmt.Sprintf("load %q: no packages returned", pattern))
	}

	for _, pkg := range loaded {
		if pkg.Module == nil || pkg.Module.Path == "" {
			failures = append(failures, fmt.Sprintf("%s: missing module metadata", pkg.ID))
			continue
		}
		expectedRoot := pkg.Module.Path + "/" + scope
		if pkg.PkgPath != expectedRoot && !strings.HasPrefix(pkg.PkgPath, expectedRoot+"/") {
			failures = append(failures, fmt.Sprintf("%s: outside requested package scope %q", pkg.PkgPath, expectedRoot))
		}
		for _, packageErr := range pkg.Errors {
			failures = append(failures, fmt.Sprintf("%s: %s", pkg.PkgPath, packageErr))
		}
		if typed {
			if pkg.Fset == nil || pkg.Types == nil || pkg.TypesInfo == nil {
				failures = append(failures, fmt.Sprintf("%s: incomplete typed package data", pkg.PkgPath))
			}
			if pkg.IllTyped {
				failures = append(failures, fmt.Sprintf("%s: package is ill-typed", pkg.PkgPath))
			}
			if pkg.Types != nil && !pkg.Types.Complete() {
				failures = append(failures, fmt.Sprintf("%s: incomplete type information", pkg.PkgPath))
			}
		}
	}
	if len(failures) != 0 {
		sort.Strings(failures)
		return nil, fmt.Errorf("package load failed:\n%s", strings.Join(failures, "\n"))
	}

	return loaded, nil
}

func packageRoot(packages []*packages.Package, scope string) string {
	return packages[0].Module.Path + "/" + scope
}

func directImportViolations(packages []*packages.Package, allowed map[string]struct{}) []string {
	var violations []string
	for _, pkg := range packages {
		for importPath := range pkg.Imports {
			if _, ok := allowed[importPath]; ok {
				continue
			}
			violations = append(violations, fmt.Sprintf("%s: disallowed direct import %s", pkg.PkgPath, importPath))
		}
	}
	sort.Strings(violations)
	return violations
}

func mapRangeViolations(packages []*packages.Package, root string) ([]string, error) {
	var violations []string
	for _, pkg := range packages {
		if len(pkg.Syntax) != len(pkg.CompiledGoFiles) {
			return nil, fmt.Errorf("%s: syntax/file count mismatch: %d syntax files, %d compiled files", pkg.PkgPath, len(pkg.Syntax), len(pkg.CompiledGoFiles))
		}
		for index, file := range pkg.Syntax {
			filename := filepath.Clean(pkg.CompiledGoFiles[index])
			if strings.HasSuffix(filename, "_test.go") {
				return nil, fmt.Errorf("%s: test file unexpectedly loaded: %s", pkg.PkgPath, filename)
			}
			ast.Inspect(file, func(node ast.Node) bool {
				rangeStmt, ok := node.(*ast.RangeStmt)
				if !ok {
					return true
				}
				typ := pkg.TypesInfo.TypeOf(rangeStmt.X)
				if typ == nil {
					violations = append(violations, fmt.Sprintf("%s: missing type for range operand", sourcePosition(pkg, root, rangeStmt)))
					return true
				}
				if _, ok := types.Unalias(typ).Underlying().(*types.Map); ok {
					violations = append(violations, fmt.Sprintf("%s: range over map", sourcePosition(pkg, root, rangeStmt)))
				}
				return true
			})
		}
	}
	sort.Strings(violations)
	return violations, nil
}

func sourcePosition(pkg *packages.Package, root string, node ast.Node) string {
	position := pkg.Fset.PositionFor(node.Pos(), false)
	filename, err := filepath.Rel(root, position.Filename)
	if err != nil {
		filename = position.Filename
	}
	return fmt.Sprintf("%s:%d:%d", filepath.ToSlash(filename), position.Line, position.Column)
}
