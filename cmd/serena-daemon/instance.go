package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"syscall"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const stateStarting, stateReady, stateDraining = "starting", "ready", "draining"

type instance struct {
	root       string
	policy     projectPolicy
	serena     string
	node       string
	catalog    *catalog
	state      string
	generation int64
	pid        int
	process    *os.Process
	stdin      io.WriteCloser
	session    *mcp.ClientSession
	leases     int
	lastUsed   time.Time
	// forced marks a generation SIGKILLed mid-edit: its caches may be from
	// an incomplete save, so they are not kept as seeds.
	forced   bool
	ready    chan struct{}
	startErr error
	// exited closes when Serena exits; gone closes once the generation left
	// the pool.
	exited chan struct{}
	gone   chan struct{}
}

// acquire returns a ready instance for root with a lease held, starting a
// generation when none runs, waiting out a draining one, or retiring a ready
// one whose policy differs. Serena paths are not policy: bindings share a generation.
func (d *daemon) acquire(ctx context.Context, root string, policy projectPolicy, serena, node string, cat *catalog) (*instance, error) {
	for {
		d.mu.Lock()
		if d.closing {
			d.mu.Unlock()
			return nil, &codedError{"restarting", "serena-daemon is shutting down; retry"}
		}
		current := d.instances[root]
		if current != nil && current.state == stateReady && !current.policy.equal(policy) {
			current.state = stateDraining
			go d.drain(current)
		}
		if current != nil && current.state == stateDraining {
			gone := current.gone
			d.mu.Unlock()
			select {
			case <-gone:
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		if current == nil {
			d.generation++
			current = &instance{root: root, policy: policy, serena: serena, node: node, catalog: cat, state: stateStarting,
				generation: d.generation, ready: make(chan struct{}), gone: make(chan struct{})}
			d.instances[root] = current
			go d.start(current)
		}
		current.leases++
		d.mu.Unlock()
		select {
		case <-current.ready:
		case <-ctx.Done():
			d.release(current)
			return nil, ctx.Err()
		}
		if current.startErr != nil {
			d.release(current)
			return nil, current.startErr
		}
		if !current.policy.equal(policy) {
			d.release(current)
			continue
		}
		return current, nil
	}
}

func (d *daemon) release(inst *instance) {
	d.mu.Lock()
	inst.leases--
	inst.lastUsed = time.Now()
	d.lastActivity = time.Now()
	d.mu.Unlock()
}

func (d *daemon) start(inst *instance) {
	err := d.launch(inst)
	d.mu.Lock()
	if err != nil {
		inst.startErr = err
	} else {
		inst.state = stateReady
		inst.lastUsed = time.Now()
	}
	d.mu.Unlock()
	close(inst.ready)
	if err != nil {
		d.finish(inst, false)
	}
}

// launch starts Serena in its own process group over pipes the daemon owns, so it can close stdin (shutdown hook) and signal the group.
func (d *daemon) launch(inst *instance) error {
	if err := d.layout.materialize(inst.root, inst.policy); err != nil {
		return err
	}
	command := exec.Command(inst.serena, "start-mcp-server", "--transport", "stdio", "--project", inst.root,
		"--context", "ide", "--agent-interface", "tools", "--mode", "no-memories")
	command.Env = d.layout.serenaEnv(inst.node)
	command.Dir = inst.root
	command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	logDir := filepath.Join(d.layout.state, "logs")
	if err := os.MkdirAll(logDir, 0o700); err != nil {
		return err
	}
	sum := sha256.Sum256([]byte(inst.root))
	logFile, err := os.OpenFile(filepath.Join(logDir, hex.EncodeToString(sum[:8])+".log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	stdin, err := command.StdinPipe()
	if err != nil {
		logFile.Close()
		return err
	}
	stdout, err := command.StdoutPipe()
	if err != nil {
		logFile.Close()
		return err
	}
	command.Stderr = logFile
	if err := command.Start(); err != nil {
		logFile.Close()
		return fmt.Errorf("start Serena: %v", err)
	}
	fmt.Fprintf(logFile, "--- generation %d pid %d %s\n", inst.generation, command.Process.Pid, time.Now().Format(time.RFC3339))
	exited := make(chan struct{})
	d.mu.Lock()
	inst.pid, inst.process, inst.stdin, inst.exited = command.Process.Pid, command.Process, stdin, exited
	d.mu.Unlock()
	go func() {
		command.Wait()
		logFile.Close()
		close(exited)
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	session, listed, err := connect(ctx, stdout, stdin)
	if err != nil {
		d.forceStop(inst)
		return err
	}
	// A running generation must offer the advertised tools; invalidate the cached
	// catalog on mismatch so the next session re-probes an upgraded Serena.
	for _, want := range inst.catalog.Tools {
		if slices.Contains(inst.policy.Excluded, want.Name) || slices.Contains(backendExcludedTools, want.Name) || (inst.policy.ReadOnly && !readOnly(want)) {
			continue // Serena itself omits excluded and read-only tools.
		}
		if !slices.ContainsFunc(listed.Tools, func(tool *mcp.Tool) bool { return tool.Name == want.Name }) {
			go session.Close()
			d.forceStop(inst)
			d.invalidateCatalog(inst.serena)
			return &codedError{"incompatible_serena", fmt.Sprintf("Serena does not offer %s", want.Name)}
		}
	}
	d.mu.Lock()
	inst.session = session
	d.mu.Unlock()
	go func() {
		<-inst.exited
		d.mu.Lock()
		keep := !inst.forced
		d.mu.Unlock()
		d.finish(inst, keep)
	}()
	return nil
}

// connect opens an MCP session and lists Serena's tools; initialize means it answers, not that indexing finished (Serena reports unready servers).
func connect(ctx context.Context, stdout io.ReadCloser, stdin io.WriteCloser) (*mcp.ClientSession, *mcp.ListToolsResult, error) {
	client := mcp.NewClient(&mcp.Implementation{Name: "serena-daemon", Version: version}, nil)
	session, err := client.Connect(ctx, &mcp.IOTransport{Reader: stdout, Writer: stdin}, nil)
	if err != nil {
		return nil, nil, err
	}
	listed, err := session.ListTools(ctx, nil)
	if err != nil {
		go session.Close()
		return nil, nil, fmt.Errorf("list Serena tools: %v", err)
	}
	return session, listed, nil
}

// finish removes the generation from the pool and, unless it was force-killed,
// copies its Go raw cache to the repository seed first: the root stays reserved
// through the copy, so a late call copies nothing once a newer generation may
// be writing those files. Serena ignores a cache it cannot load and indexes
// instead. It runs once: from start on launch failure, else from the exit watcher.
func (d *daemon) finish(inst *instance, keepSeeds bool) {
	if keepSeeds {
		if repo, err := repoKey(inst.root); err == nil {
			d.layout.keepSeeds(repo, inst.root)
		}
	}
	d.mu.Lock()
	if d.instances[inst.root] == inst {
		delete(d.instances, inst.root)
	}
	session := inst.session
	d.mu.Unlock()
	if session != nil {
		go session.Close()
	}
	close(inst.gone)
}

func exitedWithin(inst *instance, wait time.Duration) bool {
	select {
	case <-inst.exited:
		return true
	case <-time.After(wait):
		return false
	}
}

// forceStop SIGKILLs the generation's whole process group because a request in
// it may still be changing files; once Serena exited, that request changes nothing more.
func (d *daemon) forceStop(inst *instance) {
	d.mu.Lock()
	inst.state = stateDraining
	inst.forced = true
	d.mu.Unlock()
	syscall.Kill(-inst.pid, syscall.SIGKILL)
	exitedWithin(inst, 10*time.Second)
}

// drain waits for leases to reach zero, closes Serena's stdin to run its
// shutdown hook (which saves its caches), then signals Serena if it does not exit.
func (d *daemon) drain(inst *instance) {
	for {
		d.mu.Lock()
		leases := inst.leases
		d.mu.Unlock()
		if leases == 0 {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	inst.stdin.Close()
	if exitedWithin(inst, 20*time.Second) {
		return
	}
	inst.process.Signal(syscall.SIGTERM)
	if exitedWithin(inst, 5*time.Second) {
		return
	}
	inst.process.Signal(syscall.SIGKILL)
	exitedWithin(inst, 10*time.Second)
}

// reapIdle moves idle generations to draining; new requests wait for the next generation.
func (d *daemon) reapIdle(now time.Time) {
	d.mu.Lock()
	var idle []*instance
	for _, inst := range d.instances {
		if inst.state == stateReady && inst.leases == 0 && now.Sub(inst.lastUsed) >= idleTimeout {
			inst.state = stateDraining
			idle = append(idle, inst)
		}
	}
	d.mu.Unlock()
	for _, inst := range idle {
		go d.drain(inst)
	}
}
