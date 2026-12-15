# serena-daemon

A macOS daemon that lets local coding agents share one [Serena](https://github.com/oraios/serena) MCP server per Git worktree. It starts servers on demand and shuts them down after 10 minutes of inactivity.

Independent, unofficial project (not affiliated with Oraios AI). Requires a locally installed `serena` executable (`uv tool install -p 3.13 serena-agent`), auto-detected from `PATH` or standard locations unless `--serena <path>` is passed.

Built for personal use. Licensed under the [MIT License](LICENSE).
