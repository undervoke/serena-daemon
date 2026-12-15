// Command serena-daemon shares one Serena MCP server per Git root among
// agent hosts and starts and stops those servers by use.
package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

var version = "dev"

const usage = `usage:
  serena-daemon mcp [--serena <path>] [--node <path>]
  serena-daemon status
  serena-daemon stop
  serena-daemon version
  serena-daemon serve`

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "serena-daemon: %s: %s\n", errorCode(err), err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		return errors.New(usage)
	}
	command, rest := args[0], args[1:]
	if command != "mcp" && len(rest) > 0 {
		return errors.New(usage)
	}
	switch command {
	case "serve":
		return serve()
	case "mcp":
		serena, node, err := mcpFlags(rest)
		if err != nil {
			return err
		}
		serena, err = resolveSerena(serena)
		if err != nil {
			return err
		}
		return serveMCP(serena, node)
	case "version":
		fmt.Println(version)
		return nil
	case "status":
		resp, err := send(request{Op: "status"}, false)
		if errorCode(err) == "not_running" {
			fmt.Println(`{"state":"stopped"}`)
			return nil
		}
		if err := responseError(resp, err); err != nil {
			return err
		}
		fmt.Println(string(resp.Data))
		return nil
	case "stop":
		return stopDaemon()
	}
	return errors.New(usage)
}

// mcpFlags reads optional Serena and Node overrides; explicit paths must be absolute (the daemon's cwd differs).
func mcpFlags(args []string) (serena, node string, err error) {
	for index := 0; index < len(args); index++ {
		key, value, paired := strings.Cut(args[index], "=")
		if key != "--serena" && key != "--node" {
			return "", "", errors.New(usage)
		}
		if !paired {
			if index+1 >= len(args) {
				return "", "", fmt.Errorf("%s needs a path", key)
			}
			index++
			value = args[index]
		}
		if !filepath.IsAbs(value) {
			return "", "", fmt.Errorf("%s must be an absolute path", key)
		}
		if key == "--serena" {
			serena = value
		} else {
			node = value
		}
	}
	return serena, node, nil
}

// stopDaemon stops the running daemon and returns once that daemon has drained its
// in-flight calls and instances. Completion is acked over the stop connection, so a
// later daemon reusing the socket cannot delay it and an overlapping stop waits on
// the same drain.
func stopDaemon() error {
	resp, err := send(request{Op: "stop"}, false)
	if errorCode(err) == "not_running" {
		return nil
	}
	return responseError(resp, err)
}
