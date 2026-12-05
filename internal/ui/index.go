// Package ui embeds fluxd's live web console and serves it over HTTP.
//
// The console is a single-page, dark-mode application (zero emojis) that
// polls /api/stats every 500ms and provides an interactive /api/exec
// command runner.
//
// Design choices
//
//   * Dark theme (#0B0B0B background, #141414 panels, #F5B700 gold accents)
//     is easy on the eyes for operators monitoring production systems.
//
//   * Zero external dependencies: pure HTML/CSS/JS, no frameworks, no CDN.
//     The file is embedded via //go:embed and served by the HTTP server.
//
//   * /api/stats returns JSON with live op counters, WAL size, and
//     queue/DLQ depths for observability dashboards and alerting.
//
//   * /api/exec accepts a RESP-style command array and executes it live
//     against the running Coordinator, enabling ad-hoc operations from the
//     browser without redis-cli.
package ui

import _ "embed"

//go:embed index.html
var IndexHTML string

// IndexPath returns the virtual path of the embedded console.
const IndexPath = "/"
