package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// A race in acquire would start one Serena per concurrent caller instead of
// sharing a single generation.
func TestConcurrentLookupsShareOneGeneration(t *testing.T) {
	d, base, serena := newTestDaemon(t)
	root := newRepo(t, base, "repo")
	var wg sync.WaitGroup
	for range 5 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp := callTool(t, d, root, serena, "get_symbols_overview", `{"relative_path":"main.go"}`)
			if !resp.OK {
				t.Errorf("call: %s: %s", resp.Code, resp.Message)
			}
		}()
	}
	wg.Wait()
	if got := len(launches(t)); got != 1 {
		t.Fatalf("generations = %d, want 1", got)
	}
}

// A stale policy comparison would keep serving the old configuration after
// project.local.yml changes, and leak the old Serena.
func TestLocalEditRestartsGeneration(t *testing.T) {
	d, base, serena := newTestDaemon(t)
	root := newRepo(t, base, "repo")
	if resp := callTool(t, d, root, serena, "get_symbols_overview", `{"relative_path":"main.go"}`); !resp.OK {
		t.Fatalf("first call: %s: %s", resp.Code, resp.Message)
	}
	d.mu.Lock()
	oldPID := d.instances[root].pid
	d.mu.Unlock()
	local := filepath.Join(d.layout.projectFolder(root), "project.local.yml")
	if err := os.WriteFile(local, []byte("project_name: renamed\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if resp := callTool(t, d, root, serena, "get_symbols_overview", `{"relative_path":"main.go"}`); !resp.OK {
		t.Fatalf("second call: %s: %s", resp.Code, resp.Message)
	}
	if got := len(launches(t)); got != 2 {
		t.Fatalf("generations = %d, want 2", got)
	}
	waitGonePID(t, oldPID)
}

// Signalling instead of closing stdin would skip Serena's shutdown hook and
// lose the cache, so a new worktree would index from scratch.
func TestIdleDrainSeedsNextWorktree(t *testing.T) {
	d, base, serena := newTestDaemon(t)
	root := newRepo(t, base, "repo")
	if resp := callTool(t, d, root, serena, "get_symbols_overview", `{"relative_path":"main.go"}`); !resp.OK {
		t.Fatalf("call: %s: %s", resp.Code, resp.Message)
	}
	d.reapIdle(time.Now().Add(idleTimeout + time.Second))
	deadline := time.Now().Add(10 * time.Second)
	for {
		d.mu.Lock()
		n := len(d.instances)
		d.mu.Unlock()
		if n == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("generation did not drain")
		}
		time.Sleep(50 * time.Millisecond)
	}
	repo, err := repoKey(root)
	if err != nil {
		t.Fatal(err)
	}
	seed := filepath.Join(filepath.Dir(d.layout.templatePath(repo)), "seeds", rawCacheName("go"))
	data, err := os.ReadFile(seed)
	if err != nil {
		t.Fatalf("seed not saved (stdin not closed?): %v", err)
	}
	if log, _ := os.ReadFile(os.Getenv("SERENA_FAKE_LOG")); !bytes.Contains(log, []byte("graceful ")) {
		t.Fatal("Serena did not exit through its shutdown hook")
	}
	tree := filepath.Join(base, "tree")
	git(t, root, "worktree", "add", "--quiet", tree)
	tree, err = filepath.EvalSymlinks(tree)
	if err != nil {
		t.Fatal(err)
	}
	if resp := callTool(t, d, tree, serena, "get_symbols_overview", `{"relative_path":"main.go"}`); !resp.OK {
		t.Fatalf("worktree call: %s: %s", resp.Code, resp.Message)
	}
	folder := d.layout.projectFolder(tree)
	if got, err := os.ReadFile(filepath.Join(folder, rawCacheName("go"))); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("worktree not seeded from the repository seed: %q, %v", got, err)
	}
	template, _ := os.ReadFile(d.layout.templatePath(repo))
	if got, err := os.ReadFile(filepath.Join(folder, "project.yml")); err != nil || !bytes.Equal(got, template) {
		t.Fatalf("worktree project.yml differs from the shared template: %q, %v", got, err)
	}
}

// Draining without waiting for leases would kill an in-flight call; the new
// call must be served by the next generation, not the draining one.
func TestDrainWaitsForLease(t *testing.T) {
	d, base, serena := newTestDaemon(t)
	root := newRepo(t, base, "repo")
	if resp := callTool(t, d, root, serena, "get_symbols_overview", `{"relative_path":"main.go"}`); !resp.OK {
		t.Fatalf("warm call: %s: %s", resp.Code, resp.Message)
	}
	slowDone := make(chan response, 1)
	go func() {
		slowDone <- callTool(t, d, root, serena, "get_symbols_overview", `{"relative_path":"slow"}`)
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		d.mu.Lock()
		leases := d.instances[root].leases
		d.mu.Unlock()
		if leases > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("slow call never acquired a lease")
		}
		time.Sleep(20 * time.Millisecond)
	}
	local := filepath.Join(d.layout.projectFolder(root), "project.local.yml")
	if err := os.WriteFile(local, []byte("project_name: renamed\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if resp := callTool(t, d, root, serena, "get_symbols_overview", `{"relative_path":"main.go"}`); !resp.OK {
		t.Fatalf("new call: %s: %s", resp.Code, resp.Message)
	}
	if slow := <-slowDone; !slow.OK {
		t.Fatalf("in-flight call failed: %s: %s", slow.Code, slow.Message)
	}
	if got := len(launches(t)); got != 2 {
		t.Fatalf("generations = %d, want 2", got)
	}
}

// Retrying an unanswered edit could apply it twice, and a forceStop that
// leaves a broken-pipe Serena running keeps changing files after the caller
// was told it stopped.
func TestUnansweredEditIsNotRetried(t *testing.T) {
	d, base, serena := newTestDaemon(t)
	root := newRepo(t, base, "repo")
	// "exit": the fake dies on its own; "break": it breaks the session but
	// stays alive, so only forceStop's SIGKILL can end it.
	for i, mode := range []string{"exit", "break"} {
		resp := callTool(t, d, root, serena, "replace_symbol_body", `{"relative_path":"`+mode+`"}`)
		if resp.Code != "unknown_applied" {
			t.Fatalf("%s: code = %q (%s), want unknown_applied", mode, resp.Code, resp.Message)
		}
		starts := launches(t)
		if len(starts) != i+1 {
			t.Fatalf("%s: generations after failed edit = %d, want %d (no retry)", mode, len(starts), i+1)
		}
		fields := strings.Fields(starts[i])
		pid, err := strconv.Atoi(fields[len(fields)-1])
		if err != nil {
			t.Fatal(err)
		}
		waitGonePID(t, pid)
		if resp := callTool(t, d, root, serena, "get_symbols_overview", `{"relative_path":"main.go"}`); !resp.OK {
			t.Fatalf("%s: next call: %s: %s", mode, resp.Code, resp.Message)
		}
		if got := len(launches(t)); got != i+2 {
			t.Fatalf("%s: generations = %d, want %d", mode, got, i+2)
		}
	}
}

// stop must not return while an edit is still running: the daemon removes its
// socket only after draining, so a stop that raced ahead would let a caller act on
// files the edit is still changing. Delete when stop no longer waits for drain via
// post-drain socket removal.
func TestStopWaitsForInFlightEdit(t *testing.T) {
	base := shortTemp(t)
	state := filepath.Join(base, "state")
	t.Setenv("XDG_STATE_HOME", state)
	t.Setenv("SERENA_FAKE_LOG", filepath.Join(base, "launches.log"))
	serena := fakeSerenaPath(t, base)
	dir, err := stateDir()
	if err != nil {
		t.Fatal(err)
	}
	if err := startDaemon(dir); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { stopDaemon() })
	root := newRepo(t, base, "repo")

	type editResult struct {
		resp response
		err  error
	}
	editDone := make(chan editResult, 1)
	go func() {
		resp, err := send(request{Op: "call", Project: root, Tool: "replace_symbol_body",
			Arguments: json.RawMessage(`{"relative_path":"slow"}`), Serena: serena}, false)
		editDone <- editResult{resp, err}
	}()
	// Wait until the edit holds a lease, i.e. it is running inside Serena.
	deadline := time.Now().Add(15 * time.Second)
	for {
		resp, err := send(request{Op: "status"}, false)
		if err == nil && resp.OK {
			var data struct {
				Instances []struct {
					Leases int `json:"leases"`
				} `json:"instances"`
			}
			json.Unmarshal(resp.Data, &data)
			if len(data.Instances) > 0 && data.Instances[0].Leases > 0 {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("slow edit never acquired a lease")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := stopDaemon(); err != nil {
		t.Fatalf("stop: %v", err)
	}
	select {
	case r := <-editDone:
		if r.err != nil {
			t.Fatalf("slow edit transport: %v", r.err)
		}
		if !r.resp.OK {
			t.Fatalf("in-flight edit failed: %s: %s", r.resp.Code, r.resp.Message)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("stop returned while the edit was still in flight")
	}
}

// Serena normalizes language/languages aliases in each file before merging, so a
// project.local.yml override must reach the effective policy: a vue override must
// trigger the companion rename refusal, and an empty override must not leave the
// template's languages in place. Delete when the companion rename refusal or the
// project.local.yml merge is removed.
func TestLocalLanguageAliasNormalization(t *testing.T) {
	d, base, serena := newTestDaemon(t)
	root := newRepo(t, base, "repo")
	if resp := callTool(t, d, root, serena, "get_symbols_overview", `{"relative_path":"main.go"}`); !resp.OK {
		t.Fatalf("warm: %s: %s", resp.Code, resp.Message)
	}
	local := filepath.Join(d.layout.projectFolder(root), "project.local.yml")
	if err := os.WriteFile(local, []byte("languages: [vue]\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	resp := callTool(t, d, root, serena, "rename_symbol", `{"relative_path":"component.ts","name_path":"x","new_name":"y"}`)
	var result mcp.CallToolResult
	if err := json.Unmarshal(resp.Result, &result); err != nil {
		t.Fatalf("rename result unreadable: %v (code %s: %s)", err, resp.Code, resp.Message)
	}
	if !result.IsError || !strings.Contains(result.Content[0].(*mcp.TextContent).Text, "refuses") {
		t.Fatalf("vue override did not refuse the companion rename: %+v", result)
	}
	if got := len(launches(t)); got != 1 {
		t.Fatalf("refused rename started a generation: launches = %d, want 1", got)
	}
	// An empty alias override must surface as no languages, not the template's go.
	if err := os.WriteFile(local, []byte("languages: []\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if resp := callTool(t, d, root, serena, "get_symbols_overview", `{"relative_path":"main.go"}`); !resp.OK {
		t.Fatalf("empty-language call: %s: %s", resp.Code, resp.Message)
	}
	d.mu.Lock()
	langs := d.instances[root].policy.Languages
	d.mu.Unlock()
	if len(langs) != 0 {
		t.Fatalf("languages: [] override left effective languages %v, want empty", langs)
	}
}
