package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"sort"
	"sync"
	"syscall"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type request struct {
	Protocol  string          `json:"protocol"`
	Op        string          `json:"op"`
	Project   string          `json:"project,omitempty"`
	Tool      string          `json:"tool,omitempty"`
	Arguments json.RawMessage `json:"arguments,omitempty"`
	// Serena and Node are the caller's binding; the daemon holds none of its
	// own, and a generation keeps the paths it was started with.
	Serena   string `json:"serena,omitempty"`
	Node     string `json:"node,omitempty"`
	readOnly bool
}

type response struct {
	OK      bool            `json:"ok"`
	Code    string          `json:"code,omitempty"`
	Message string          `json:"message,omitempty"`
	Root    string          `json:"root,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Data    json.RawMessage `json:"data,omitempty"`
}

// responseError turns a transport error or a daemon refusal into one error.
func responseError(resp response, err error) error {
	if err != nil {
		return err
	}
	if !resp.OK {
		return &codedError{resp.Code, resp.Message}
	}
	return nil
}

type daemon struct {
	layout       layout
	mu           sync.Mutex
	instances    map[string]*instance
	catalogs     map[string]*catalog
	generation   int64
	lastActivity time.Time
	closing      bool
	projectMu    sync.Mutex
	stopping     chan struct{}
	stopOnce     sync.Once
	requests     sync.WaitGroup
	// drained closes once this daemon's generations have drained; stop requests
	// wait on it and ack over their own connection, so a later daemon reusing the
	// socket cannot delay or mislead them.
	drained chan struct{}
}

func serve() error {
	dir, err := stateDir()
	if err != nil {
		return err
	}
	lock, held, err := tryLock(filepath.Join(dir, "daemon.lock"))
	if err != nil {
		return err
	}
	if held {
		return nil
	}
	defer lock.Close()
	d := &daemon{layout: layout{state: dir, serenaHome: filepath.Join(dir, "serena-home")},
		instances: map[string]*instance{}, catalogs: map[string]*catalog{}, lastActivity: time.Now(), stopping: make(chan struct{}), drained: make(chan struct{})}
	if err := d.layout.ensureSerenaConfig(); err != nil {
		return err
	}
	path := socketPath(dir)
	os.Remove(path)
	listener, err := net.Listen("unix", path)
	if err != nil {
		return err
	}
	// Keep the socket file until exit; stop completion is acked over the connection,
	// not inferred from the socket, so a reused socket cannot mislead a waiting stop.
	listener.(*net.UnixListener).SetUnlinkOnClose(false)
	if err := os.Chmod(path, 0o600); err != nil {
		listener.Close()
		return err
	}
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		select {
		case <-signals:
		case <-d.stopping:
		}
		d.shutdown()
		d.stopAll()
		close(d.drained)
		listener.Close()
	}()
	go d.idleLoop()
	for {
		conn, err := listener.Accept()
		if err != nil {
			break
		}
		d.requests.Add(1)
		go func() {
			defer d.requests.Done()
			d.handle(conn)
		}()
	}
	d.requests.Wait()
	os.Remove(path)
	return nil
}

func (d *daemon) shutdown() {
	d.stopOnce.Do(func() { close(d.stopping) })
}

// stopAll drains every generation; in-flight requests keep their leases until
// Serena answers. closing is set under the pool lock, so no acquire admitted
// after this snapshot can start a generation.
func (d *daemon) stopAll() {
	d.mu.Lock()
	d.closing = true
	var all []*instance
	for _, inst := range d.instances {
		all = append(all, inst)
	}
	d.mu.Unlock()
	for _, inst := range all {
		<-inst.ready
		d.mu.Lock()
		if inst.startErr == nil && inst.state == stateReady {
			inst.state = stateDraining
			go d.drain(inst)
		}
		d.mu.Unlock()
		<-inst.gone
	}
}

func (d *daemon) idleLoop() {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-d.stopping:
			return
		case now := <-ticker.C:
			d.reapIdle(now)
			d.mu.Lock()
			idle := len(d.instances) == 0 && now.Sub(d.lastActivity) >= idleTimeout
			d.mu.Unlock()
			if idle {
				d.shutdown()
				return
			}
		}
	}
}

func (d *daemon) handle(conn net.Conn) {
	defer conn.Close()
	line, err := bufio.NewReader(conn).ReadBytes('\n')
	if err != nil {
		return
	}
	var req request
	resp := response{}
	if err := json.Unmarshal(line, &req); err != nil {
		resp = response{Code: "bad_request", Message: err.Error()}
	} else if req.Protocol != protocol {
		resp = response{Code: "incompatible", Message: fmt.Sprintf("incompatible client protocol %q (daemon speaks %q); restart the session", req.Protocol, protocol)}
	} else {
		d.mu.Lock()
		d.lastActivity = time.Now()
		d.mu.Unlock()
		resp = d.dispatch(req)
	}
	out, _ := json.Marshal(resp)
	conn.Write(append(out, '\n'))
}

func (d *daemon) dispatch(req request) response {
	switch req.Op {
	case "status":
		data, _ := json.Marshal(d.status())
		return response{OK: true, Data: data}
	case "stop":
		d.shutdown()
		<-d.drained
		return response{OK: true, Message: "stopped"}
	case "project", "call":
	default:
		return response{Code: "bad_request", Message: fmt.Sprintf("unknown op %q", req.Op)}
	}
	root, err := projectRoot(req.Project)
	if err != nil {
		return response{Code: errorCode(err), Message: err.Error()}
	}
	// Project setup is serialized: Serena's project create also rewrites the
	// shared serena_config.yml.
	d.projectMu.Lock()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	policy, err := d.layout.ensureProject(ctx, root, req.Serena, req.Node)
	cancel()
	d.projectMu.Unlock()
	if err != nil {
		return response{Code: errorCode(err), Message: err.Error()}
	}
	if req.Op == "project" {
		return response{OK: true, Root: root}
	}
	result, err := d.call(root, policy, req.Tool, req.Arguments, req.Serena, req.Node)
	if err != nil {
		return response{Code: errorCode(err), Message: err.Error()}
	}
	return response{OK: true, Root: root, Result: result}
}

func toolError(message string) json.RawMessage {
	out, _ := json.Marshal(mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: message}}, IsError: true})
	return out
}

// call forwards one tool call within one overall deadline, one attempt. A
// JSON-RPC error proves Serena answered without running the tool only while
// ctx is live: on cancellation the SDK joins ctx.Err() with its own closing
// error, which is itself a JSON-RPC error. Any other failure leaves the
// outcome unknown. An edit is never retried: its generation is SIGKILLed
// first, so the files to inspect no longer change. A failed lookup drains its
// generation: after a transport failure the session is unusable.
func (d *daemon) catalogFor(serena, node string) (*catalog, error) {
	key, err := catalogKey(serena)
	if err != nil {
		return nil, err
	}
	d.mu.Lock()
	cat := d.catalogs[key]
	d.mu.Unlock()
	if cat != nil {
		return cat, nil
	}
	cat, err = loadCatalog(d.layout.state, serena, node)
	if err != nil {
		return nil, err
	}
	d.mu.Lock()
	d.catalogs[key] = cat
	d.mu.Unlock()
	return cat, nil
}

func (d *daemon) invalidateCatalog(serena string) {
	if key, err := catalogKey(serena); err == nil {
		d.mu.Lock()
		delete(d.catalogs, key)
		d.mu.Unlock()
	}
	invalidateCatalog(d.layout.state, serena)
}

func (d *daemon) call(root string, policy projectPolicy, name string, raw json.RawMessage, serena, node string) (json.RawMessage, error) {
	cat, err := d.catalogFor(serena, node)
	if err != nil {
		return nil, err
	}
	tool, ok := cat.tool(name)
	if !ok || slices.Contains(policy.Excluded, name) || (policy.ReadOnly && !readOnly(tool)) {
		return toolError(fmt.Sprintf("tool %q is not available for this project", name)), nil
	}
	arguments := map[string]any{}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &arguments); err != nil {
			return toolError("arguments must be a JSON object: " + err.Error()), nil
		}
	}
	if name == "rename_symbol" {
		relative, _ := arguments["relative_path"].(string)
		if renameBlocked(policy.Languages, relative) {
			return toolError(fmt.Sprintf("rename_symbol refuses %q: this project configures a Vue, Svelte or Astro server, and renaming through those companion servers can corrupt files", relative)), nil
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	inst, err := d.acquire(ctx, root, policy, serena, node, cat)
	if err != nil {
		return nil, err
	}
	result, err := inst.session.CallTool(ctx, &mcp.CallToolParams{Name: name, Arguments: arguments})
	if err == nil {
		d.release(inst)
		return json.Marshal(result)
	}
	var answer *jsonrpc.Error
	if ctx.Err() == nil && errors.As(err, &answer) {
		d.release(inst)
		return nil, err
	}
	if !readOnly(tool) {
		d.forceStop(inst)
		d.release(inst)
		return nil, &codedError{"unknown_applied", fmt.Sprintf("%s did not finish (%v); its Serena generation was stopped so it changes nothing more, and the edit may be partly applied. Inspect the files before retrying", name, err)}
	}
	d.release(inst)
	d.mu.Lock()
	if inst.state == stateReady {
		inst.state = stateDraining
		go d.drain(inst)
	}
	d.mu.Unlock()
	return nil, err
}

func (d *daemon) status() map[string]any {
	d.mu.Lock()
	defer d.mu.Unlock()
	instances := make([]map[string]any, 0, len(d.instances))
	for _, inst := range d.instances {
		instances = append(instances, map[string]any{"root": inst.root, "state": inst.state, "generation": inst.generation,
			"pid": inst.pid, "leases": inst.leases, "policy": inst.policy, "serena": inst.serena, "node": inst.node})
	}
	sort.Slice(instances, func(i, j int) bool { return instances[i]["root"].(string) < instances[j]["root"].(string) })
	return map[string]any{"pid": os.Getpid(), "state_dir": d.layout.state, "version": version, "instances": instances}
}
