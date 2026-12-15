package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

var backendOptionalTools = []string{"get_diagnostics_for_symbol"}

// backendExcludedTools stays operator/host-side: the dashboard is operator-only and
// raw text search/replace duplicates host tools. Written every startup so installs reset.
var backendExcludedTools = []string{"open_dashboard", "replace_content", "search_for_pattern"}

func readOnly(tool *mcp.Tool) bool {
	return tool.Annotations != nil && tool.Annotations.ReadOnlyHint
}

const setProject = "serena_set_project"

var setProjectTool = &mcp.Tool{
	Name:        setProject,
	Title:       "Set Serena Project",
	Description: "The Serena tools serve the Git repository this session was started in until this tool moves them to the Git repository or worktree containing `path`. On failure nothing changes.",
	InputSchema: json.RawMessage(`{"type":"object","properties":{"path":{"type":"string","description":"An absolute path inside the target Git work tree."}},"required":["path"]}`),
	Annotations: &mcp.ToolAnnotations{Title: "Set Serena Project", ReadOnlyHint: true},
}

// companionExtensions are the extensions the Vue, Svelte and Astro servers
// claim besides their own files: they pass rename to a TS companion while
// holding their own files open, which can corrupt the edit (seen with Vue;
// Svelte and Astro take the same path in their source).
var companionExtensions = []string{
	".vue", ".svelte", ".astro",
	".ts", ".tsx", ".js", ".jsx", ".mts", ".mtsx", ".cts", ".ctsx", ".mjs", ".mjsx", ".cjs", ".cjsx",
}

// renameBlocked reports a rename the companion servers would corrupt.
func renameBlocked(languages []string, relative string) bool {
	companion := slices.ContainsFunc(languages, func(language string) bool {
		return language == "vue" || language == "svelte" || language == "astro"
	})
	return companion && slices.Contains(companionExtensions, strings.ToLower(path.Ext(relative)))
}

// serveMCP serves one host MCP connection over stdio. The catalog is loaded
// from the local cache (or probed once per Serena version) without contacting
// the daemon or Git, so project failures never kill the session.
func serveMCP(serena, node string) error {
	dir, err := stateDir()
	if err != nil {
		return err
	}
	cat, err := loadCatalog(dir, serena, node)
	if err != nil {
		return err
	}
	cwd, err := os.Getwd()
	if err != nil {
		return err
	}
	return newProxyServer(cat, serena, node, cwd).Run(context.Background(), &mcp.StdioTransport{})
}

// newProxyServer builds the proxy's MCP server. The bound path starts as the
// proxy's working directory; the daemon resolves the Git root per call.
func newProxyServer(cat *catalog, serena, node, cwd string) *mcp.Server {
	bound := &binding{path: cwd}
	server := mcp.NewServer(&mcp.Implementation{Name: "serena", Version: version}, &mcp.ServerOptions{Instructions: cat.Instructions})
	for _, tool := range cat.Tools {
		registered := *tool
		isReadOnly := readOnly(&registered)
		// Serena's output schema only wraps the text as {"result": text}; hosts
		// that honor it show that wrapper as escaped JSON, so offer the text alone.
		registered.OutputSchema = nil
		server.AddTool(&registered, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return bound.call(serena, node, registered.Name, isReadOnly, req.Params.Arguments), nil
		})
	}
	server.AddTool(setProjectTool, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return bound.setProject(serena, node, req.Params.Arguments), nil
	})
	return server
}

// binding is the project path one MCP connection sends with every call.
type binding struct {
	mu   sync.Mutex
	path string
}

func (b *binding) call(serena, node, name string, isReadOnly bool, arguments json.RawMessage) *mcp.CallToolResult {
	b.mu.Lock()
	path := b.path
	b.mu.Unlock()
	resp, err := send(request{Op: "call", Project: path, Tool: name, Arguments: arguments, Serena: serena, Node: node, readOnly: isReadOnly}, true)
	if err := responseError(resp, err); err != nil {
		return toolFailure(err)
	}
	var result mcp.CallToolResult
	if err := json.Unmarshal(resp.Result, &result); err != nil {
		return toolFailure(fmt.Errorf("serena-daemon sent an unreadable result: %v", err))
	}
	result.StructuredContent = nil
	return &result
}

func (b *binding) setProject(serena, node string, arguments json.RawMessage) *mcp.CallToolResult {
	var input struct {
		Path string `json:"path"`
	}
	if err := json.Unmarshal(arguments, &input); err != nil || !filepath.IsAbs(input.Path) {
		return toolFailure(errors.New("path must be an absolute path inside the target Git work tree"))
	}
	resp, err := send(request{Op: "project", Project: input.Path, Serena: serena, Node: node}, true)
	if err := responseError(resp, err); err != nil {
		return toolFailure(err)
	}
	b.mu.Lock()
	b.path = resp.Root
	b.mu.Unlock()
	return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "Serena tools now serve " + resp.Root}}}
}

func toolFailure(err error) *mcp.CallToolResult {
	message := "serena-daemon: " + errorCode(err) + ": " + err.Error()
	return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: message}}, IsError: true}
}
