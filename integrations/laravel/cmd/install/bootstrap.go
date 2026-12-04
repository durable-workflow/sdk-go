package main

import (
	"bytes"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

var errManualBootstrap = errors.New("unsupported Laravel Options declaration")

func wireBootstrap(source []byte, registryPath string) ([]byte, error) {
	positions := token.NewFileSet()
	file, err := parser.ParseFile(positions, "bootstrap/app.go", source, parser.ParseComments)
	if err != nil {
		return nil, fmt.Errorf("read bootstrap/app.go: %w", err)
	}
	imports := importAliases(file)
	laravel := imports["go.laravel.com"]
	options := optionsLiteral(file, laravel)
	if options == nil {
		return nil, errManualBootstrap
	}
	packages := packagesLiteral(options, laravel)
	if packages == nil {
		return nil, errManualBootstrap
	}
	if packages != options && hasProvider(packages, imports[integration]) {
		return source, nil
	}
	adapter, registry, additions := providerImports(file, imports, registryPath)
	if !token.IsIdentifier(adapter) || adapter == "_" || !token.IsIdentifier(registry) || registry == "_" {
		return nil, errManualBootstrap
	}
	provider := adapter + ".New(" + registry + ".Register)"
	if packages == options {
		provider = "Packages: []" + laravel + ".Package{" + provider + "}"
	}
	result := insertProvider(source, positions.Position(packages.Lbrace).Offset, provider)
	if additions != "" {
		first := file.Decls[0].(*ast.GenDecl)
		pos := first.Pos()
		if first.Doc != nil {
			pos = first.Doc.Pos()
		}
		result = insertText(result, positions.Position(pos).Offset, "import (\n"+additions+")\n\n")
	}
	if _, err := parser.ParseFile(token.NewFileSet(), "bootstrap/app.go", result, parser.SkipObjectResolution); err != nil {
		return nil, fmt.Errorf("validate proposed bootstrap/app.go: %w", err)
	}
	return result, nil
}

func importAliases(file *ast.File) map[string]string {
	imports := make(map[string]string)
	for _, link := range file.Imports {
		path, _ := strconv.Unquote(link.Path.Value)
		name := filepath.Base(path)
		if path == "go.laravel.com" {
			name = "laravel"
		} else if path == integration {
			name = "dwlaravel"
		}
		if link.Name != nil {
			name = link.Name.Name
		}
		imports[path] = name
	}
	return imports
}

func optionsLiteral(file *ast.File, laravel string) *ast.CompositeLit {
	if !token.IsIdentifier(laravel) || laravel == "_" {
		return nil
	}
	for _, decl := range file.Decls {
		function, ok := decl.(*ast.FuncDecl)
		if ok && function.Recv == nil && function.Name.Name == "Options" {
			return returnedOptions(function.Body, laravel)
		}
	}
	return nil
}

func returnedOptions(body *ast.BlockStmt, laravel string) *ast.CompositeLit {
	if body == nil || len(body.List) == 0 {
		return nil
	}
	statement, ok := body.List[len(body.List)-1].(*ast.ReturnStmt)
	if !ok || len(statement.Results) != 1 {
		return nil
	}
	literal, ok := statement.Results[0].(*ast.CompositeLit)
	if !ok || !selector(literal.Type, laravel, "Options") {
		return nil
	}
	otherReturn := false
	ast.Inspect(body, func(node ast.Node) bool {
		if _, closure := node.(*ast.FuncLit); closure {
			return false
		}
		if candidate, ok := node.(*ast.ReturnStmt); ok && candidate != statement {
			otherReturn = true
		}
		return !otherReturn
	})
	if otherReturn {
		return nil
	}
	return literal
}

func packagesLiteral(options *ast.CompositeLit, laravel string) *ast.CompositeLit {
	packages := options
	for _, element := range options.Elts {
		field, ok := element.(*ast.KeyValueExpr)
		if !ok {
			return nil
		}
		key, named := field.Key.(*ast.Ident)
		if !named || key.Name != "Packages" {
			continue
		}
		packages, ok = field.Value.(*ast.CompositeLit)
		if !ok {
			return nil
		}
		slice, ok := packages.Type.(*ast.ArrayType)
		if !ok || slice.Len != nil || !selector(slice.Elt, laravel, "Package") {
			return nil
		}
	}
	return packages
}

func hasProvider(packages *ast.CompositeLit, alias string) bool {
	found := false
	ast.Inspect(packages, func(node ast.Node) bool {
		if call, ok := node.(*ast.CallExpr); ok && selector(call.Fun, alias, "New") {
			found = true
		}
		return !found
	})
	return found
}

func providerImports(file *ast.File, imports map[string]string, registryPath string) (string, string, string) {
	var additions strings.Builder
	used := make(map[string]bool)
	ast.Inspect(file, func(node ast.Node) bool {
		if name, ok := node.(*ast.Ident); ok {
			used[name.Name] = true
		}
		return true
	})
	for _, name := range imports {
		used[name] = true
	}
	add := func(path, base string) string {
		if existing := imports[path]; existing != "" {
			return existing
		}
		name := base
		for i := 2; used[name]; i++ {
			name = base + strconv.Itoa(i)
		}
		used[name] = true
		fmt.Fprintf(&additions, "\t%s %q\n", name, path)
		return name
	}
	adapter := add(integration, "dwlaravel")
	registry := add(registryPath, "durable")
	return adapter, registry, additions.String()
}

func insertProvider(source []byte, brace int, provider string) []byte {
	trailing := bytes.TrimLeft(source[brace+1:], " \t")
	newline := "\n"
	if bytes.HasPrefix(trailing, []byte("\r\n")) {
		newline = "\r\n"
	}
	if !bytes.HasPrefix(trailing, []byte(newline)) {
		return insertText(source, brace+1, provider+", ")
	}
	line := bytes.LastIndexByte(source[:brace], '\n') + 1
	prefix := source[line:brace]
	indent := prefix[:len(prefix)-len(bytes.TrimLeft(prefix, " \t"))]
	return insertText(source, brace+1, newline+string(indent)+"\t"+provider+",")
}

func selector(expression ast.Expr, base, name string) bool {
	selected, ok := expression.(*ast.SelectorExpr)
	if !ok || selected.Sel.Name != name {
		return false
	}
	identifier, ok := selected.X.(*ast.Ident)
	return ok && identifier.Name == base
}

func insertText(source []byte, offset int, addition string) []byte {
	output := make([]byte, 0, len(source)+len(addition))
	output = append(output, source[:offset]...)
	output = append(output, addition...)
	return append(output, source[offset:]...)
}

func planRegistry(root string) (*fileChange, error) {
	exists, err := existingRegistry(filepath.Join(root, "durable"))
	if err != nil || exists {
		return nil, err
	}
	change, err := readChange(root, "durable/durable.go", true, 0644)
	if err != nil {
		return nil, err
	}
	if change.existed {
		return nil, errors.New("durable/durable.go already exists; add Register and register the provider manually")
	}
	change.after = []byte(`package durable

import "go.durable-workflow.com/sdk/worker"

// Register adds this application's workflows and activities to the worker.
func Register(registry *worker.Registry) error {
	return nil
}
`)
	return &change, nil
}

func existingRegistry(dir string) (bool, error) {
	info, err := os.Lstat(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !info.IsDir() {
		return false, errors.New("durable must be a regular directory")
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false, err
	}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") || strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") {
			continue
		}
		if entry.Type()&os.ModeSymlink != 0 {
			return false, fmt.Errorf("check existing registry in durable/%s manually", name)
		}
		found, err := registersWorkflows(filepath.Join(dir, name))
		if err != nil || found {
			return found, err
		}
	}
	return false, nil
}

func registersWorkflows(path string) (bool, error) {
	file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
	if err != nil {
		return false, err
	}
	if file.Name.Name != "durable" {
		return false, fmt.Errorf("%s uses a custom package name; register its provider manually", path)
	}
	for _, declaration := range file.Decls {
		if function, ok := declaration.(*ast.FuncDecl); ok && function.Recv == nil && function.Name.Name == "Register" {
			return true, nil
		}
	}
	return false, nil
}
