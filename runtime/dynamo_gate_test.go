package runtime_test

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// In nanoRP mode DynamoDB is off: the writers and the spool are nil, and a use of rt.Dynamo.Main, .History or
// .Spool that doesn't first ask rt.Dynamo.Enabled() is a nil dereference waiting for its code path. Upstream adds
// such uses with most releases and a merge brings them in without a conflict (mailroom took four of them with v26.3.167,
// one on every webhook call), so this reads the source instead of waiting for each path to be exercised: every
// function that touches the writers has to check Enabled() before it does.
func TestDynamoUsesAreGated(t *testing.T) {
	root := ".."
	fset := token.NewFileSet()
	var ungated []string
	checked := 0

	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			// the test helpers set the services up themselves, they aren't paths the service runs
			if path != root && (strings.HasPrefix(d.Name(), ".") || d.Name() == "testsuite" || d.Name() == "testdata") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}

		f, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}

		for _, decl := range f.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}

			gate := token.NoPos // the first <x>.Dynamo.Enabled() of the function
			var uses []token.Pos

			ast.Inspect(fn.Body, func(n ast.Node) bool {
				sel, ok := n.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				if inner, ok := sel.X.(*ast.SelectorExpr); ok && inner.Sel.Name == "Dynamo" {
					switch sel.Sel.Name {
					case "Enabled":
						if gate == token.NoPos || sel.Pos() < gate {
							gate = sel.Pos()
						}
					case "Main", "History", "Spool":
						uses = append(uses, sel.Pos())
					}
				}
				return true
			})

			for _, use := range uses {
				checked++
				if gate == token.NoPos || gate > use {
					ungated = append(ungated, fmt.Sprintf("%s in %s()", fset.Position(use), fn.Name.Name))
				}
			}
		}
		return nil
	})
	require.NoError(t, err)

	// if this is zero the walk or the pattern broke, and the test would pass while checking nothing
	assert.Greater(t, checked, 3, "expected to find the DynamoDB uses of the service")
	assert.Empty(t, ungated, "DynamoDB used without a Dynamo.Enabled() check before it (nil writers in nanoRP mode)")
}
