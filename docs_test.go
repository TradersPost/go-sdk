package traderspost

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// The Go snippets of the documentation are compiled, so that they cannot drift from the package: every ```go block of the README (and of
// the Go page of the documentation when SDK_DOCS_DIR names the folder that holds sdks-go.md) is written into a temporary package of this
// module and compiled (go build with -gcflags=-e, which lists every error, not the first only). A block is one of
//
//   - a program (it starts with `package main`), which is checked as it is;
//   - top-level declarations (it starts with func, type or const): they are added to a package;
//   - statements, as the documentation's examples are: they run in a function that has ctx, client, err and the ids the page says are
//     in scope (accountID, orderID, strategyID, tradeID, id, input, stream).
//
// Only "declared and not used" and "imported and not used" are tolerated, since a snippet shows a call and not what is done with it.
func TestDocumentationSnippetsCompile(t *testing.T) {
	goTool, err := exec.LookPath("go")
	if err != nil {
		t.Skip("no go tool on the PATH")
	}
	files := []string{"README.md"}
	if dir := os.Getenv("SDK_DOCS_DIR"); dir != "" {
		files = append(files, filepath.Join(dir, "sdks-go.md"))
	}
	work, err := os.MkdirTemp(".", "doccheck-")
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if os.Getenv("SDK_DOCS_KEEP") == "" {
			os.RemoveAll(work)
		}
	}()

	count := 0
	for index, file := range files {
		var declarations []string
		source, err := os.ReadFile(file)
		if err != nil {
			t.Fatalf("the documentation %s cannot be read: %v", file, err)
		}
		for i, block := range goBlocks(string(source)) {
			count++
			name := fmt.Sprintf("%s block %d", filepath.Base(file), i+1)
			switch kind := classify(block); kind {
			case "program":
				dir := filepath.Join(work, fmt.Sprintf("program%d", count))
				if err := os.Mkdir(dir, 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte(block), 0o644); err != nil {
					t.Fatal(err)
				}
			case "declarations":
				declarations = append(declarations, fmt.Sprintf("// %s\n%s", name, block))
			default:
				declarations = append(declarations, wrapStatements(count, name, block))
			}
		}
		if len(declarations) == 0 {
			continue
		}
		pkg := "package snippets\n\nimport (\n\t\"context\"\n\t\"crypto/tls\"\n\t\"crypto/x509\"\n\t\"errors\"\n\t\"fmt\"\n\t\"log\"\n\t\"net/http\"\n\t\"os\"\n\t\"strings\"\n\t\"sync\"\n\t\"testing\"\n\t\"time\"\n\n\t\"github.com/TradersPost/traderspost-go-sdk\"\n)\n\nvar (\n\t_ = errors.New\n\t_ = fmt.Sprint\n\t_ = log.Print\n\t_ = http.StatusOK\n\t_ = tls.VersionTLS12\n\t_ = x509.NewCertPool\n\t_ = os.Getenv\n\t_ = strings.TrimSpace\n\t_ = (*testing.T)(nil)\n\t_ = time.Second\n\t_ = sync.OnceFunc\n\t_ = context.Background\n)\n\n" + strings.Join(declarations, "\n\n") + "\n"
		dir := filepath.Join(work, fmt.Sprintf("snippets%d", index))
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "snippets.go"), []byte(pkg), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if count == 0 {
		t.Fatal("no Go snippet found in the documentation")
	}
	command := exec.Command(goTool, "build", "-gcflags=-e", "-o", os.DevNull, "./"+filepath.ToSlash(work)+"/...")
	output, _ := command.CombinedOutput()
	var problems []string
	for _, line := range strings.Split(string(output), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") || strings.Contains(line, "declared and not used") || strings.Contains(line, "imported and not used") {
			continue
		}
		problems = append(problems, line)
	}
	if len(problems) > 0 {
		t.Fatalf("a Go snippet of the documentation does not compile:\n%s", strings.Join(problems, "\n"))
	}
	t.Logf("%d Go snippets of %s compile", count, strings.Join(files, ", "))
}

// The README's token provider is run, not only compiled: a cancelled call must not lose a refresh token the server has rotated. The tests
// are testdata/readme/clientfor_test.go.txt, run in a temporary package with the README's block.
func TestTheDocumentedTokenProviderKeepsARotatedRefreshToken(t *testing.T) {
	goTool, err := exec.LookPath("go")
	if err != nil {
		t.Skip("no go tool on the PATH")
	}
	source, err := os.ReadFile("README.md")
	if err != nil {
		t.Fatal(err)
	}
	tests, err := os.ReadFile(filepath.Join("testdata", "readme", "clientfor_test.go.txt"))
	if err != nil {
		t.Fatal(err)
	}
	var block string
	for _, candidate := range goBlocks(string(source)) {
		if strings.Contains(candidate, "\nfunc clientFor(") {
			block = candidate
		}
	}
	if block == "" {
		t.Fatal("the README has no clientFor block")
	}
	work, err := os.MkdirTemp(".", "readmecheck-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(work)
	snippet := "package snippet\n\nimport (\n\t\"context\"\n\t\"errors\"\n\t\"log\"\n\t\"sync\"\n\t\"time\"\n\n\t\"github.com/TradersPost/traderspost-go-sdk\"\n)\n\n" + block
	for name, content := range map[string][]byte{"snippet.go": []byte(snippet), "snippet_test.go": tests} {
		if err := os.WriteFile(filepath.Join(work, name), content, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	output, err := exec.Command(goTool, "test", "-timeout=1m", "./"+filepath.ToSlash(work)).CombinedOutput()
	if err != nil {
		t.Fatalf("the documented token provider does not behave:\n%s", output)
	}
}

var goFence = regexp.MustCompile("(?s)```go\n(.*?)```")

func goBlocks(markdown string) []string {
	var blocks []string
	for _, match := range goFence.FindAllStringSubmatch(strings.ReplaceAll(markdown, "\r\n", "\n"), -1) {
		blocks = append(blocks, match[1])
	}
	return blocks
}

func classify(block string) string {
	for _, line := range strings.Split(block, "\n") {
		line = strings.TrimSpace(line)
		switch {
		case line == "" || strings.HasPrefix(line, "//"):
			continue
		case strings.HasPrefix(line, "package "):
			return "program"
		case strings.HasPrefix(line, "func "), strings.HasPrefix(line, "type "), strings.HasPrefix(line, "const "):
			return "declarations"
		default:
			return "statements"
		}
	}
	return "statements"
}

// wrapStatements puts statements in a function that has what the documentation says is in scope, unless the statements declare it.
func wrapStatements(n int, name, block string) string {
	scope := []struct{ name, kind string }{
		{"ctx", "context.Context"}, {"client", "*traderspost.Client"}, {"err", "error"}, {"accountID", "string"}, {"orderID", "string"},
		{"strategyID", "string"}, {"tradeID", "string"}, {"id", "string"}, {"input", "*traderspost.CreateOrderInput"}, {"stream", "*traderspost.Stream"},
	}
	var params []string
	for _, v := range scope {
		declared := regexp.MustCompile(`(?m)^\s*(?:[\w, ]*\b)?` + v.name + `\b[\w, ]*:=`).MatchString(block)
		if v.name == "err" {
			continue // err is declared in the body, so that `x, err :=` and `_, err =` both work
		}
		if !declared {
			params = append(params, v.name+" "+v.kind)
		}
	}
	return fmt.Sprintf("// %s\nfunc snippet%d(%s) error {\n\tvar err error\n\t_ = err\n%s\n\treturn nil\n}", name, n, strings.Join(params, ", "), block)
}
