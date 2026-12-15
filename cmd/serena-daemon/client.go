package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"
)

const (
	protocol = "serena-daemon/2"
	// idleTimeout reclaims an instance, and then the daemon, after this long
	// without requests; the hosts' MCP connection units cannot count sessions.
	idleTimeout = 10 * time.Minute
)

// stateDir is private to the user: the socket is trusted on same-user
// grounds only.
func stateDir() (string, error) {
	base := os.Getenv("XDG_STATE_HOME")
	if base == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", err
		}
		base = filepath.Join(home, ".local", "state")
	}
	dir := filepath.Join(base, "serena-daemon")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", err
	}
	return dir, nil
}

func socketPath(dir string) string { return filepath.Join(dir, "daemon.sock") }

// tryLock takes an exclusive flock without blocking; held reports another holder.
func tryLock(path string) (file *os.File, held bool, err error) {
	file, err = os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, false, err
	}
	if err = syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		file.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, true, nil
		}
		return nil, false, err
	}
	return file, false, nil
}

// writeFileAtomic replaces path through a 0600 temp file (os.CreateTemp's mode).
func writeFileAtomic(path string, data []byte) error {
	temp, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".*")
	if err != nil {
		return err
	}
	defer os.Remove(temp.Name())
	if _, err := temp.Write(data); err != nil {
		temp.Close()
		return err
	}
	if err := temp.Close(); err != nil {
		return err
	}
	return os.Rename(temp.Name(), path)
}

// codedError carries a stable code that clients and host adapters branch on.
type codedError struct {
	code    string
	message string
}

func (e *codedError) Error() string { return e.message }

func errorCode(err error) string {
	var coded *codedError
	if errors.As(err, &coded) {
		return coded.code
	}
	return "failed"
}

// send delivers one request, starting the daemon when none answers. It resends
// only when the daemon refused before acting (restarting) or never received it.
func send(req request, autostart bool) (response, error) {
	dir, err := stateDir()
	if err != nil {
		return response{}, err
	}
	path := socketPath(dir)
	req.Protocol = protocol
	deadline := time.Now().Add(90 * time.Second)
	for {
		conn, dialErr := net.DialTimeout("unix", path, 2*time.Second)
		if dialErr == nil {
			resp, written, err := exchange(conn, req)
			if err != nil {
				// A delivered edit may already run in Serena even though the
				// daemon died before answering.
				if written && req.Op == "call" && !req.readOnly {
					return response{}, &codedError{"unknown_applied", fmt.Sprintf("serena-daemon closed the connection after receiving %s (%v); the edit may or may not have been applied — inspect the files before retrying", req.Tool, err)}
				}
				return response{}, fmt.Errorf("serena-daemon closed the connection before answering: %v", err)
			}
			if resp.Code != "restarting" {
				return resp, nil
			}
		} else if !autostart {
			return response{}, &codedError{"not_running", "serena-daemon is not running"}
		} else if err := startDaemon(dir); err != nil {
			return response{}, err
		}
		if time.Now().After(deadline) {
			return response{}, errors.New("serena-daemon did not become available")
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func exchange(conn net.Conn, req request) (resp response, written bool, err error) {
	defer conn.Close()
	data, err := json.Marshal(req)
	if err != nil {
		return response{}, false, err
	}
	if _, err := conn.Write(append(data, '\n')); err != nil {
		return response{}, false, err
	}
	reader := bufio.NewReaderSize(conn, 1<<20)
	line, err := reader.ReadBytes('\n')
	if err != nil {
		return response{}, true, err
	}
	return resp, true, json.Unmarshal(line, &resp)
}

// acquireLock polls tryLock until it holds an exclusive lock or timeout elapses.
func acquireLock(path string, timeout time.Duration) (*os.File, error) {
	deadline := time.Now().Add(timeout)
	for {
		file, held, err := tryLock(path)
		if err != nil {
			return nil, err
		}
		if !held {
			return file, nil
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("timed out waiting for %s", filepath.Base(path))
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// startDaemon spawns one detached daemon under the launch lock. While an old
// daemon still holds daemon.lock (draining for a stop) it only waits.
func startDaemon(dir string) error {
	launch, err := acquireLock(filepath.Join(dir, "launch.lock"), 30*time.Second)
	if err != nil {
		return err
	}
	defer launch.Close()
	path := socketPath(dir)
	lock, held, err := tryLock(filepath.Join(dir, "daemon.lock"))
	if err != nil {
		return err
	}
	if held {
		return nil
	}
	lock.Close()
	executable, err := os.Executable()
	if err != nil {
		return err
	}
	logDir := filepath.Join(dir, "logs")
	if err := os.MkdirAll(logDir, 0o700); err != nil {
		return err
	}
	logFile, err := os.OpenFile(filepath.Join(logDir, "daemon.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	defer logFile.Close()
	command := exec.Command(executable, "serve")
	command.Dir = dir
	command.Stdout, command.Stderr = logFile, logFile
	command.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := command.Start(); err != nil {
		return fmt.Errorf("start serena-daemon: %v", err)
	}
	go command.Wait()
	deadline := time.Now().Add(15 * time.Second)
	for {
		if conn, err := net.DialTimeout("unix", path, 200*time.Millisecond); err == nil {
			conn.Close()
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("serena-daemon did not open its socket; see %s", logFile.Name())
		}
		time.Sleep(100 * time.Millisecond)
	}
}
