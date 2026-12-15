package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const serenaInstallHint = "uv tool install -p 3.13 serena-agent"

// catalog caches one Serena executable's advertised instructions and tools on
// disk under the daemon state directory so the proxy answers MCP initialize and
// tools/list without starting Serena on every session.
type catalog struct {
	Instructions string      `json:"instructions"`
	Tools        []*mcp.Tool `json:"tools"`
}

func (c *catalog) tool(name string) (*mcp.Tool, bool) {
	for _, tool := range c.Tools {
		if tool.Name == name {
			return tool, true
		}
	}
	return nil, false
}

// resolveSerena validates an explicit Serena path or locates the executable in
// PATH and standard macOS install locations.
func resolveSerena(explicit string) (string, error) {
	if explicit != "" {
		if !isExecutable(explicit) {
			return "", &codedError{"serena_not_found", fmt.Sprintf("serena executable not found at %s; install Serena with `%s` or pass a valid --serena <path>", explicit, serenaInstallHint)}
		}
		return explicit, nil
	}
	if found, err := exec.LookPath("serena"); err == nil {
		if abs, err := filepath.Abs(found); err == nil && isExecutable(abs) {
			return abs, nil
		}
	}
	var candidates []string
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		candidates = append(candidates, filepath.Join(home, ".local", "bin", "serena"))
	}
	candidates = append(candidates, "/opt/homebrew/bin/serena", "/usr/local/bin/serena")
	for _, candidate := range candidates {
		if isExecutable(candidate) {
			return candidate, nil
		}
	}
	return "", &codedError{"serena_not_found", fmt.Sprintf("serena executable not found in PATH or standard locations (~/.local/bin/serena, /opt/homebrew/bin/serena, /usr/local/bin/serena); install Serena with `%s` or pass --serena <path>", serenaInstallHint)}
}

func isExecutable(path string) bool {
	info, err := os.Stat(path)
	return err == nil && !info.IsDir() && info.Mode()&0o111 != 0
}

// catalogKey fingerprints a Serena executable and the daemon's fixed tool
// filters so upgrades or flag changes miss stale cache files automatically.
func catalogKey(serena string) (string, error) {
	resolved, err := filepath.EvalSymlinks(serena)
	if err != nil {
		resolved = serena
	}
	info, err := os.Stat(resolved)
	if err != nil || info.IsDir() {
		return "", &codedError{"serena_not_found", fmt.Sprintf("serena executable not accessible at %s; install Serena with `%s` or pass a valid --serena <path>", serena, serenaInstallHint)}
	}
	sum := sha256.New()
	fmt.Fprintf(sum, "v1\x00%s\x00%d\x00%d\x00%s\x00%s\n",
		resolved, info.Size(), info.ModTime().UnixNano(),
		strings.Join(backendExcludedTools, ","),
		strings.Join(backendOptionalTools, ","),
	)
	return hex.EncodeToString(sum.Sum(nil)[:16]), nil
}

func catalogCachePath(state, key string) string {
	return filepath.Join(state, "catalog", key+".json")
}

func readCatalog(path string) (*catalog, bool) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, false
	}
	var cat catalog
	if err := json.Unmarshal(data, &cat); err != nil || len(cat.Tools) == 0 {
		return nil, false
	}
	return &cat, true
}

// loadCatalog returns the cached catalog for serena, probing Serena once under
// a per-key lock when the cache is absent or unreadable.
func loadCatalog(state, serena, node string) (*catalog, error) {
	key, err := catalogKey(serena)
	if err != nil {
		return nil, err
	}
	path := catalogCachePath(state, key)
	if cat, ok := readCatalog(path); ok {
		return cat, nil
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	lock, err := acquireLock(filepath.Join(dir, key+".lock"), 2*time.Minute)
	if err != nil {
		return nil, err
	}
	defer lock.Close()
	if cat, ok := readCatalog(path); ok {
		return cat, nil
	}
	cat, err := probeCatalog(serena, node)
	if err != nil {
		return nil, err
	}
	data, err := json.Marshal(cat)
	if err != nil {
		return nil, err
	}
	if err := writeFileAtomic(path, data); err != nil {
		return nil, err
	}
	return cat, nil
}

func invalidateCatalog(state, serena string) {
	if key, err := catalogKey(serena); err == nil {
		os.Remove(catalogCachePath(state, key))
	}
}

// prepareProbeProject creates an isolated temporary layout and empty project
// with no language servers so probing Serena never touches user state or LSPs.
func prepareProbeProject() (base, root string, probeLayout layout, err error) {
	base, err = os.MkdirTemp("", "serena-probe-*")
	if err != nil {
		return "", "", layout{}, err
	}
	if real, err := filepath.EvalSymlinks(base); err == nil {
		base = real
	}
	probeLayout = layout{state: base, serenaHome: filepath.Join(base, "serena-home")}
	if err := probeLayout.ensureSerenaConfig(); err != nil {
		os.RemoveAll(base)
		return "", "", layout{}, err
	}
	root = filepath.Join(base, "project")
	folder := probeLayout.projectFolder(root)
	if err := os.MkdirAll(root, 0o700); err != nil {
		os.RemoveAll(base)
		return "", "", layout{}, err
	}
	if err := os.MkdirAll(folder, 0o700); err != nil {
		os.RemoveAll(base)
		return "", "", layout{}, err
	}
	if err := writeFileAtomic(filepath.Join(folder, "project.yml"), []byte("project_name: probe\nlanguage_servers: []\n")); err != nil {
		os.RemoveAll(base)
		return "", "", layout{}, err
	}
	return base, root, probeLayout, nil
}

// probeCatalog launches Serena once against an empty temporary project to
// capture its advertised instructions and tool schemas.
func probeCatalog(serena, node string) (*catalog, error) {
	base, root, probeLayout, err := prepareProbeProject()
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(base)

	command := exec.Command(serena, "start-mcp-server", "--transport", "stdio", "--project", root,
		"--context", "ide", "--agent-interface", "tools", "--mode", "no-memories")
	command.Env = probeLayout.serenaEnv(node)
	command.Dir = root
	command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	var stderr bytes.Buffer
	command.Stderr = &stderr
	stdin, err := command.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := command.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := command.Start(); err != nil {
		return nil, fmt.Errorf("probe Serena: %v", err)
	}
	exited := make(chan struct{})
	go func() {
		command.Wait()
		close(exited)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	session, listed, err := connect(ctx, stdout, stdin)
	if err != nil {
		if stopProbeProcess(stdin, command.Process.Pid, exited) {
			if msg := trimTail(stderr.String(), 2000); msg != "" {
				return nil, fmt.Errorf("probe Serena: %v: %s", err, msg)
			}
		}
		return nil, fmt.Errorf("probe Serena: %v", err)
	}
	instructions := ""
	if init := session.InitializeResult(); init != nil {
		instructions = init.Instructions
	}
	cat := &catalog{Instructions: instructions, Tools: listed.Tools}
	go session.Close()
	stopProbeProcess(stdin, command.Process.Pid, exited)
	if len(cat.Tools) == 0 {
		return nil, errors.New("probe Serena: server returned no tools")
	}
	return cat, nil
}

func stopProbeProcess(stdin io.Closer, pid int, exited <-chan struct{}) bool {
	stdin.Close()
	select {
	case <-exited:
		return true
	case <-time.After(3 * time.Second):
	}
	syscall.Kill(-pid, syscall.SIGKILL)
	select {
	case <-exited:
		return true
	case <-time.After(5 * time.Second):
		return false
	}
}

func trimTail(s string, limit int) string {
	s = strings.TrimSpace(s)
	if len(s) > limit {
		return s[len(s)-limit:]
	}
	return s
}
