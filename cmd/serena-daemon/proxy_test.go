package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// A project-dependent exit would show the host a dead MCP server: the proxy
// must probe and cache the catalog without Git or the daemon, and keep the
// connection usable when a project has no languages. Delete when the proxy no
// longer serves a cached catalog before starting Serena.
func TestProxyCachedCatalog(t *testing.T) {
	base := shortTemp(t)
	state := filepath.Join(base, "state")
	t.Setenv("XDG_STATE_HOME", state)
	t.Setenv("SERENA_FAKE_LOG", filepath.Join(base, "launches.log"))
	serena := fakeSerenaPath(t, base)
	dir, err := stateDir()
	if err != nil {
		t.Fatal(err)
	}
	cat, err := loadCatalog(dir, serena, "")
	if err != nil {
		t.Fatal(err)
	}
	if got := len(launches(t)); got != 1 {
		t.Fatalf("catalog probe launches = %d, want 1", got)
	}
	// A second load must read the cached catalog without spawning Serena again.
	cached, err := loadCatalog(dir, serena, "")
	if err != nil {
		t.Fatal(err)
	}
	if got := len(launches(t)); got != 1 {
		t.Fatalf("cached catalog load spawned Serena: launches = %d, want 1", got)
	}
	if cached.Instructions != fakeInstructions || len(cached.Tools) != len(fakeTools) {
		t.Fatalf("cached catalog mismatch: instructions=%q tools=%d", cached.Instructions, len(cached.Tools))
	}

	ctx := context.Background()
	client := mcp.NewClient(&mcp.Implementation{Name: "host", Version: "test"}, nil)

	// A non-Git directory with no daemon running still lists every tool.
	server := newProxyServer(cat, serena, "", filepath.Join(base, "plain"))
	serverTransport, clientTransport := mcp.NewInMemoryTransports()
	ss, err := server.Connect(ctx, serverTransport, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ss.Close()
	session, err := client.Connect(ctx, clientTransport, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	// A newProxyServer refactor that drops the instructions option would never
	// tell agents to read Serena's manual; delete when the proxy stops
	// forwarding instructions.
	if got := session.InitializeResult().Instructions; got != cat.Instructions {
		t.Errorf("client instructions = %q, want %q", got, cat.Instructions)
	}
	listed, err := session.ListTools(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(listed.Tools) != len(cat.Tools)+1 {
		t.Fatalf("listed %d tools, want %d", len(listed.Tools), len(cat.Tools)+1)
	}
	byName := map[string]*mcp.Tool{}
	for _, tool := range listed.Tools {
		byName[tool.Name] = tool
	}
	for _, want := range cat.Tools {
		got, ok := byName[want.Name]
		if !ok {
			t.Errorf("missing tool %s", want.Name)
			continue
		}
		if got.OutputSchema != nil {
			t.Errorf("%s advertises an output schema", want.Name)
		}
	}
	if _, ok := byName[setProject]; !ok {
		t.Errorf("missing %s", setProject)
	}
	if _, err := os.Stat(socketPath(filepath.Join(state, "serena-daemon"))); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("listing tools started the daemon")
	}

	// A repository whose template lists no languages is left to Serena: the daemon
	// forwards the call to the backend instead of refusing it, and the connection stays usable.
	root := newRepo(t, base, "repo")
	repo, err := repoKey(root)
	if err != nil {
		t.Fatal(err)
	}
	templatePath := filepath.Join(state, "serena-daemon", "repos", repo, "project.yml")
	if err := os.MkdirAll(filepath.Dir(templatePath), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(templatePath, []byte("language_servers: []\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { stopDaemon() })
	serverB := newProxyServer(cat, serena, "", root)
	stB, ctB := mcp.NewInMemoryTransports()
	ssB, err := serverB.Connect(ctx, stB, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ssB.Close()
	sessionB, err := client.Connect(ctx, ctB, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer sessionB.Close()
	result, err := sessionB.CallTool(ctx, &mcp.CallToolParams{Name: "get_symbols_overview", Arguments: map[string]any{"relative_path": "main.go"}})
	if err != nil {
		t.Fatalf("call transport error: %v", err)
	}
	if text := result.Content[0].(*mcp.TextContent).Text; result.IsError || !strings.Contains(text, "get_symbols_overview ok") {
		t.Fatalf("empty-language call was not forwarded to Serena: isError=%v text=%q", result.IsError, text)
	}
	again, err := sessionB.ListTools(ctx, nil)
	if err != nil || len(again.Tools) != len(cat.Tools)+1 {
		t.Fatalf("connection unusable after the call: %v", err)
	}
}
