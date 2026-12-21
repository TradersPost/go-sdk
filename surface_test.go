package traderspost

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"regexp"
	"sort"
	"strings"
	"testing"
)

// generatorLayer matches what the generator makes besides the models: the request builders, the services, the API client and its
// configuration, and the Written/Previewed/Outcome wrappers of a dry run. None of it is part of the public surface: the client and
// the models its signatures name are.
var generatorLayer = regexp.MustCompile(`^(Api.+Request|APIClient|NewAPIClient|Configuration|NewConfiguration|GenericOpenAPIError|NewGenericOpenAPIError|JsonCheck|XmlCheck|CacheExpires|IsNil|MappedNullable|Ptr[A-Z]\w*|Context[A-Z]\w*|ServerConfigurations?|ServerVariable|BasicAuth|APIKey|[A-Z]\w*Service|.+(Written|Previewed|Outcome)|.+(Written|Previewed)As.+Outcome)$`)

// exportedNames are the exported top-level names of the package (its types, functions, variables and constants) without its tests.
func exportedNames(t *testing.T) []string {
	t.Helper()
	packages, err := parser.ParseDir(token.NewFileSet(), ".", func(info fs.FileInfo) bool {
		return !strings.HasSuffix(info.Name(), "_test.go")
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, pkg := range packages {
		for _, file := range pkg.Files {
			for _, declaration := range file.Decls {
				switch d := declaration.(type) {
				case *ast.FuncDecl:
					if d.Recv == nil && d.Name.IsExported() {
						seen[d.Name.Name] = true
					}
				case *ast.GenDecl:
					for _, spec := range d.Specs {
						switch s := spec.(type) {
						case *ast.TypeSpec:
							if s.Name.IsExported() {
								seen[s.Name.Name] = true
							}
						case *ast.ValueSpec:
							for _, name := range s.Names {
								if name.IsExported() {
									seen[name.Name] = true
								}
							}
						}
					}
				}
			}
		}
	}
	names := make([]string, 0, len(seen))
	for name := range seen {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func TestThePublicPackageExposesTheClientAndItsModelsButNoneOfTheGeneratorLayer(t *testing.T) {
	names := exportedNames(t)
	var leaked []string
	for _, name := range names {
		if generatorLayer.MatchString(name) {
			leaked = append(leaked, name)
		}
	}
	if len(leaked) > 0 {
		t.Fatalf("%d generator names are exported, for example %v", len(leaked), leaked[:min(len(leaked), 8)])
	}
	for _, name := range []string{"Client", "NewClient", "Error", "Problem", "Strategy", "OrdersAPI", "Stream", "NewStream", "Decimal"} {
		if sort.SearchStrings(names, name) == len(names) || names[sort.SearchStrings(names, name)] != name {
			t.Errorf("%s is not exported", name)
		}
	}
	t.Logf("%d exported names", len(names))
}
