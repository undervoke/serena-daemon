package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	yaml "go.yaml.in/yaml/v4"
)

const fakeInstructions = "Call fake instructions before editing."

var fakeTools = []*mcp.Tool{
	{
		Name:         "get_symbols_overview",
		Description:  "Test read-only symbol lookup.",
		InputSchema:  json.RawMessage(`{"type":"object","properties":{"relative_path":{"type":"string"}},"required":["relative_path"]}`),
		OutputSchema: json.RawMessage(`{"type":"object","properties":{"result":{"type":"string"}},"required":["result"]}`),
		Annotations:  &mcp.ToolAnnotations{ReadOnlyHint: true},
	},
	{
		Name:         "replace_symbol_body",
		Description:  "Test destructive symbol edit.",
		InputSchema:  json.RawMessage(`{"type":"object","properties":{"relative_path":{"type":"string"}},"required":["relative_path"]}`),
		OutputSchema: json.RawMessage(`{"type":"object","properties":{"result":{"type":"string"}},"required":["result"]}`),
		Annotations:  &mcp.ToolAnnotations{DestructiveHint: ptrBool(true)},
	},
	{
		Name:         "rename_symbol",
		Description:  "Test destructive symbol rename.",
		InputSchema:  json.RawMessage(`{"type":"object","properties":{"relative_path":{"type":"string"},"name_path":{"type":"string"},"new_name":{"type":"string"}},"required":["relative_path","name_path","new_name"]}`),
		OutputSchema: json.RawMessage(`{"type":"object","properties":{"result":{"type":"string"}},"required":["result"]}`),
		Annotations:  &mcp.ToolAnnotations{DestructiveHint: ptrBool(true)},
	},
}

func ptrBool(v bool) *bool { return &v }

// TestMain re-executes this test binary as the fake Serena (linked under the
// name serena) and as the daemon (serve), so tests drive the production
// launch paths rather than an injected interface.
func TestMain(m *testing.M) {
	switch {
	case filepath.Base(os.Args[0]) == "serena":
		fakeSerena()
		os.Exit(0)
	case len(os.Args) > 1 && os.Args[1] == "serve":
		if err := serve(); err != nil {
			fmt.Fprintln(os.Stderr, "serena-daemon:", err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// fakeSerena answers project create and serves the snapshot tools over stdio.
// relative_path steers it: "exit" exits without answering, "break" corrupts
// the stream and blocks alive, "slow" sleeps. On stdin EOF it writes the Go raw
// cache, as Serena's shutdown hook does, and exits cleanly.
func fakeSerena() {
	// The daemon closes the pipe when a call fails; without this, the SDK's
	// next write to the closed stdout (fd 1) would self-kill via SIGPIPE and
	// hide whether the daemon's SIGKILL actually ended the process.
	sigpipe := make(chan os.Signal, 1)
	signal.Notify(sigpipe, syscall.SIGPIPE)
	args := os.Args[1:]
	create := len(args) >= 3 && args[0] == "project" && args[1] == "create"
	root := ""
	if create {
		root = args[2]
	} else {
		for i, arg := range args {
			if arg == "--project" && i+1 < len(args) {
				root = args[i+1]
			}
		}
	}
	folder := fakeProjectFolder(root)
	log := func(line string) {
		if path := os.Getenv("SERENA_FAKE_LOG"); path != "" {
			if f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600); err == nil {
				fmt.Fprintln(f, line)
				f.Close()
			}
		}
	}
	if create {
		os.MkdirAll(folder, 0o700)
		os.WriteFile(filepath.Join(folder, "project.yml"), []byte("project_name: fake\nlanguage_servers: [go]\n"), 0o600)
		log("create " + root)
		return
	}
	log(fmt.Sprintf("start %s pid %d", root, os.Getpid()))
	var broke atomic.Bool
	server := mcp.NewServer(&mcp.Implementation{Name: "serena", Version: "fake"}, &mcp.ServerOptions{Instructions: fakeInstructions})
	for _, tool := range fakeTools {
		tool := *tool
		server.AddTool(&tool, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			var arguments struct {
				RelativePath string `json:"relative_path"`
			}
			json.Unmarshal(req.Params.Arguments, &arguments)
			switch arguments.RelativePath {
			case "exit":
				os.Exit(1)
			case "break":
				broke.Store(true)
				// Corrupt the stream so the daemon's call fails, but keep this
				// process alive (closing stdout would self-kill via SIGPIPE).
				os.Stdout.WriteString("not json-rpc\n")
				select {}
			case "slow":
				time.Sleep(700 * time.Millisecond)
			}
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: tool.Name + " ok " + arguments.RelativePath}}}, nil
		})
	}
	server.Run(context.Background(), &mcp.StdioTransport{})
	if broke.Load() {
		// The session is broken but the process must stay alive, so only the
		// daemon's SIGKILL ends it; do not run the shutdown hook.
		select {}
	}
	cache := filepath.Join(folder, rawCacheName("go"))
	os.MkdirAll(filepath.Dir(cache), 0o700)
	os.WriteFile(cache, []byte(fmt.Sprintf("raw-cache-%d", os.Getpid())), 0o600)
	log("graceful " + root)
}

// fakeProjectFolder expands the daemon-configured folder location, so the
// fake writes where Serena would.
func fakeProjectFolder(root string) string {
	data, _ := os.ReadFile(filepath.Join(os.Getenv("SERENA_HOME"), "serena_config.yml"))
	var config struct {
		Folder string `yaml:"project_serena_folder_location"`
	}
	yaml.Unmarshal(data, &config)
	return filepath.Join(strings.ReplaceAll(config.Folder, "$projectDir", root))
}

// shortTemp is a temp dir under /tmp: a macOS Unix socket path is limited to
// 103 bytes, and t.TempDir's /var/folders path is too long.
func shortTemp(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "sd")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return dir
}

func git(t *testing.T, dir string, args ...string) {
	t.Helper()
	if out, err := exec.Command("git", append([]string{"-C", dir}, args...)...).CombinedOutput(); err != nil {
		t.Fatalf("git %v: %v: %s", args, err, out)
	}
}

// newRepo creates a committed Git repository and returns its realpath root.
func newRepo(t *testing.T, base, name string) string {
	t.Helper()
	root := filepath.Join(base, name)
	if err := os.MkdirAll(root, 0o700); err != nil {
		t.Fatal(err)
	}
	git(t, root, "init", "--quiet")
	git(t, root, "config", "user.email", "test@example.com")
	git(t, root, "config", "user.name", "test")
	if err := os.WriteFile(filepath.Join(root, "main.go"), []byte("package main\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	git(t, root, "add", ".")
	git(t, root, "commit", "--quiet", "-m", "init")
	real, err := filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}
	return real
}

// fakeSerenaPath links this test binary under the name serena.
func fakeSerenaPath(t *testing.T, base string) string {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(base, "serena")
	if err := os.Symlink(executable, path); err != nil {
		t.Fatal(err)
	}
	return path
}

// newTestDaemon builds a daemon on a temporary state dir with the fake Serena
// bound, without the socket loop.
func newTestDaemon(t *testing.T) (*daemon, string, string) {
	t.Helper()
	base := shortTemp(t)
	state := filepath.Join(base, "state")
	serena := fakeSerenaPath(t, base)
	// Warm the catalog cache before enabling launch logging, matching how a proxy
	// primes the catalog before forwarding project calls.
	if _, err := loadCatalog(state, serena, ""); err != nil {
		t.Fatal(err)
	}
	t.Setenv("SERENA_FAKE_LOG", filepath.Join(base, "launches.log"))
	d := &daemon{layout: layout{state: state, serenaHome: filepath.Join(state, "serena-home")},
		instances: map[string]*instance{}, catalogs: map[string]*catalog{}, lastActivity: time.Now(), stopping: make(chan struct{}), drained: make(chan struct{})}
	if err := d.layout.ensureSerenaConfig(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.stopAll() })
	return d, base, serena
}

func callTool(t *testing.T, d *daemon, root, serena, tool, arguments string) response {
	t.Helper()
	return d.dispatch(request{Op: "call", Project: root, Tool: tool, Arguments: json.RawMessage(arguments), Serena: serena})
}

// launches returns the fake Serena's recorded generation starts.
func launches(t *testing.T) []string {
	t.Helper()
	data, err := os.ReadFile(os.Getenv("SERENA_FAKE_LOG"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	var starts []string
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		if strings.HasPrefix(line, "start ") {
			starts = append(starts, line)
		}
	}
	return starts
}

func waitGonePID(t *testing.T, pid int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if errors.Is(syscall.Kill(pid, 0), syscall.ESRCH) {
			return
		}
		if time.Now().After(deadline) {
			// Reap the leak so cleanup's stopAll can finish; the assertion
			// still reports that the daemon left the process running.
			syscall.Kill(-pid, syscall.SIGKILL)
			t.Fatalf("process %d still runs", pid)
		}
		time.Sleep(50 * time.Millisecond)
	}
}
