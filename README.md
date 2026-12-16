# Gullix-core

<p align="center">
  <b>A QUIC-based peer-to-peer NAT traversal engine written in Go.</b><br/>
  Connect machines behind NAT or firewalls directly by public key — direct when possible, relayed when not.
</p>

<p align="center">
  <a href="https://github.com/X140J/Gullix-core/actions/workflows/go.yml"><img src="https://github.com/X140J/Gullix-core/actions/workflows/go.yml/badge.svg" alt="Build Status"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-AGPL--3.0-blue.svg" alt="License: AGPL-3.0"></a>
  <a href="https://go.dev/dl/"><img src="https://img.shields.io/badge/go-1.27%2B-00ADD8.svg" alt="Go 1.27+"></a>
  <a href="#supported-platforms"><img src="https://img.shields.io/badge/platform-linux%20%7C%20windows-lightgrey.svg" alt="Platforms"></a>
</p>

[English](README.md) | [中文文档](README_zh.md)

---
## Ecosystem

- [Gullord/Gullix](https://github.com/Gullord/Gullix) — the Gullix desktop
  application / ecosystem built on top of this core.
  
## What is Gullix-core?

Gullix-core is the networking kernel of the Gullix desktop ecosystem. It builds
end-to-end encrypted tunnels between peers identified by **Ed25519 public keys**
instead of IP addresses, so a node behind CGNAT, a home router or a corporate
firewall can still be reached — and can still reach others.

Unlike a classic reverse proxy, there is no central data plane. A publicly
reachable **lighthouse** node helps peers discover each other; traffic then flows
directly over QUIC (UDP), or through a one-hop relay chosen by live RTT when a
direct path cannot be established. Every peer proves possession of its private
key with a challenge-response signature before any data is accepted, and an
operator can gate unknown peers through a whitelist or an interactive approval
stream.

The core ships with:

- a local-only **gRPC control API** (TLS + per-node `PassKey`) used by the TUI and
  the desktop app,
- **TCP/UDP port forwarding** between peers,
- a **TUN mode** that joins peers into a virtual L3 network,
- **NAT behaviour diagnostics** (STUN / RFC 5780 mapping and filtering tests),
- latency, per-peer traffic counters, a connection map and connection history.

## Table of Contents

- [Architecture](#architecture)
- [Features](#features)
- [Quick start](#quick-start)
  - [Build](#build)
  - [Initialize a node](#initialize-a-node)
  - [Run](#run)
- [Example usage](#example-usage)
  - [Connect two nodes](#connect-two-nodes)
  - [Expose a TCP service to a peer](#expose-a-tcp-service-to-a-peer)
  - [TUN mode](#tun-mode)
  - [Relay fallback](#relay-fallback)
  - [Network diagnostics](#network-diagnostics)
- [Configuration reference](#configuration-reference)
- [gRPC API](#grpc-api)
- [Deploy on Linux](#deploy-on-linux)
- [Supported platforms](#supported-platforms)
- [Development and release](#development-and-release)
- [Security notes](#security-notes)
- [Documentation](#documentation)
- [License](#license)

## Architecture

```text
              ┌───────────────────────────────────────┐
              │  TUI / desktop app (local only)       │
              │  gRPC over TLS · header x-gullix-key  │
              └───────────────────┬───────────────────┘
                                  │ 127.0.0.1:9000
              ┌───────────────────▼───────────────────┐
              │              Gullix-core              │
              │  jetty_nat  NAT / QUIC / identity     │
              │  engine     gRPC control plane        │
              │  tui        terminal client           │
              └──────┬───────────────────┬────────────┘
                     │ QUIC (UDP)        │ TUN (L3)
        ┌────────────▼───────┐   ┌───────▼────────────┐
        │ Peer A (behind NAT)│   │ Peer B (behind NAT)│
        └────────┬───────────┘   └───────┬────────────┘
                 │   direct hole punch   │
                 └──────────┬────────────┘
                            │ if direct fails
                 ┌──────────▼───────────┐
                 │ Lighthouse / relay   │
                 │ discovery + 1-hop    │
                 └──────────────────────┘
```

Key design points:

| Component | Responsibility |
| --- | --- |
| `jetty_nat` | QUIC transport, hole punching, control/data streams, identity verification, whitelist and approval, forwarding, TUN, relay, latency and traffic accounting |
| `engine` | Local gRPC `CoreEngine` service, external-approval bridge, TLS + `PassKey` authentication |
| `tui` | Terminal client; connects to the already-running core, never opens the network itself |
| `core_grpc` / `jetty_grpc` | Generated protobuf code for the local API and the peer-to-peer protocol |
| `auth` | Ed25519 key pair and IPC `PassKey` generation |
| `tun` / `stun` | Platform TUN devices (Linux / Windows) and STUN helpers |

A peer connection carries one control stream plus on-demand data streams over a
single QUIC connection. The control stream performs the identity challenge,
exchanges status heartbeats and carries forwarding and relay signalling; payload
traffic never leaves the QUIC connection unless a relay is explicitly involved.

## Features

| Area | Capabilities |
| --- | --- |
| **Identity & trust** | Ed25519 key pairs generated per node; challenge-response signature on every inbound connection; constant-time comparison of the local `PassKey`; whitelist file; optional interactive approval (`BindConnectEvent`) with a configurable timeout; deny-by-default on timeout, missing subscriber or rejection |
| **Transport** | QUIC over UDP with TLS 1.3, one UDP port per node, multiplexed control/data streams, keepalive-driven online/offline status |
| **Discovery** | Lighthouse auto-connect address plus `config/autoconn` targets (public keys or `host:port`); a single `Connect` entry point resolves address, public key and relay automatically |
| **Relay** | Explicit relay through a chosen node, or automatic one-hop relay that probes online neighbours and picks the smallest sum of RTTs, falling back on failure |
| **Forwarding** | Advertised TCP/UDP services from a JSON rule file; start, list, stop and delete forwarding sessions through the API; both sides report forward state |
| **TUN mode** | Virtual L3 network between peers with a configurable IP pool and gateway; optional automatic forwarding and host network copy; Linux `/dev/net/tun`, Windows wintun |
| **Observability** | Per-peer latency, bytes sent/received, loss rate, connection map (topology view), append-only connection history under `tmp/`, structured network diagnostics in `GetViewInfo` |
| **NAT diagnostics** | STUN binding and RFC 5780 mapping/filtering discovery with a background refresh every 10 minutes; pure Go, no coturn or CGO |
| **Operations** | Strict configuration validation with typed errors, fail-closed on invalid input, foreground process that suits systemd, CGO-free cross-compiled binaries |

## Quick start

### Build

Requires **Go 1.27 or newer**.

```bash
git clone https://github.com/X140J/Gullix-core.git
cd Gullix-core

# Core engine
go build -trimpath -ldflags "-s -w" -o gullix-core .

# Initializer (creates a fresh identity, never overwrites one)
go build -trimpath -ldflags "-s -w" -o gullix-init ./cmd/gullix-init

# Optional terminal UI (client of a running core)
go build -trimpath -ldflags "-s -w" -o gullix-tui ./cmd
```

### Initialize a node

The initializer writes `config/core.ini` and `config/whitelist`, generating an
Ed25519 identity and a local IPC `PassKey`. It refuses to run if an identity
already exists, so it is safe to retry.

```bash
chmod 700 config                 # Linux: the config directory must be 0700
./gullix-init --name node-a --port 5502
```

The generated identity is this node's only credential:

- **Back it up.** Losing `config/core.ini` means losing the node identity and
  every authorization granted to its public key.
- **Never commit it.** `config/core.ini` is already ignored by `.gitignore`.
- **Keep permissions tight.** `0700` for `config/`, `0600` for `core.ini` and
  `whitelist`.
- **Whitelist starts open.** `gullix-init` writes `WhiteListMode = false` and
  `AuthApproveTimeout = 0` (meaning the 30 s default). Before exposing the node,
  put peer keys into `config/whitelist` and set `WhiteListMode = true`.

> **Do not start from the example config.** The loader treats an INI with an empty
> `PublicKey`, `PrivateKey` or `PassKey` as incomplete and **generates and writes
> back a new one**. Starting from `config/core.ini.example` or from a partially
> restored backup silently creates a new node identity.

### Run

```bash
./gullix-core      # core engine, foreground, Ctrl-C to stop
./gullix-tui       # optional TUI; talks to the local core over gRPC
```

The core reads `./config/core.ini` relative to its working directory, writes
`logs/core.log`, and listens on:

- `UDP <listenPort>` (default `5502`) for peer traffic,
- `127.0.0.1:9000` for the local gRPC API.

Both the TUI and the desktop app must run with the same working directory (or at
least the same `config/core.ini` and `CoreGRPCAddr`).

## Example usage

### Connect two nodes

Node A and node B each run a core. With `WhiteListMode = true`, B only accepts
keys listed in **B's** `config/whitelist` — add A's public key there:

```text
# config/whitelist on node B
# format: <64-char hex Ed25519 public key> = <note>
3f1c9a...e7 = node-a
```

Then connect from A by public key (addresses also work: `host:port`,
`[IPv6]:port` or a domain):

```text
# In the TUI on node A
connect 3f1c9a...e7
```

With `WhiteListMode = true` and an empty whitelist, everyone is denied. When an
unknown peer arrives and an application is subscribed to `BindConnectEvent`, the
core asks the operator to approve the connection (default timeout 30 s,
`AuthApproveTimeout`); approval can optionally persist the peer's key into the
whitelist. If nobody is subscribed, or the request times out, the peer is
rejected.

### Upgrade peer connections

Upgrade both endpoints and any relay nodes. Peer connections now use a signed
proof bound to the current QUIC session, so older builds that sign the raw
challenge must also be upgraded.

### Expose a TCP service to a peer

Node B runs a service on `127.0.0.1:25565` and advertises it in
`config/forward`:

```json
{
  "node-b|127.0.0.1:25565|tcp": {
    "name": "node-b|127.0.0.1:25565|tcp",
    "notice": "Minecraft server",
    "lAddr": "127.0.0.1:25565",
    "proto": "tcp"
  }
}
```

Enable forwarding in `config/core.ini`:

```ini
[ForwardConfig]
On          = true
ForwardPath = ./config/forward
```

Enable forwarding on both nodes and put each peer's public key in the other
node's `config/whitelist`. If A should connect to B's service through
`127.0.0.1:25565` on A, grant `forward_dial` for `127.0.0.1:25565/tcp` to A's
key on B and `forward_listen` for the same endpoint to B's key on A. See
[Peer permissions](#peer-permissions) for the file format.

On B, call `StartForwardByName` with A as `InfoName`. Set `Forward.LAddr` to
B's service address and `Forward.RAddr` to A's listening address. The node
that starts the forward dials `LAddr`, and its peer binds `RAddr`. Both TCP
and UDP use the same authorization rules. Use `GetInfoForwards` to list
sessions and `StopOnForwardServer` or `DeleteForward` to end them.

### TUN mode

Joining peers into a virtual network requires elevated privileges:

- **Linux**: `iproute2`, `/dev/net/tun`, `CAP_NET_ADMIN` (or root).
- **Windows**: `wintun.dll` next to `gullix-core.exe` and an elevated process.

```ini
[TunConfig]
On          = true
AutoForward = false
IPPool      = 192.168.90.0/24
Gateway     = 192.168.90.1
CopyNetWork = false
```

Set `tun_join` for the other node's whitelisted public key on both endpoints.
Connect to the peer and call `StartTunMode` with its name. The receiving node
allocates a `/24` from `10.240.0.0/16`. The host alias uses the peer's public
key as `gx-<first 32 hex characters>.gullix`.

### Relay fallback

Direct hole punching fails on symmetric NATs and some CGNAT deployments.
Gullix-core then uses a one-hop relay:

- `RelayConnect` — relay through an explicitly chosen node.
- `AutoRelayConnect` — probe online direct neighbours in parallel (bounded
  concurrency), pick the peer with the smallest sum of the two RTTs, and fall
  back to the next candidate if the relay refuses.

The default lighthouse (`scpu.top:5504`) is a convenience rendezvous node, not a
trusted party: payload traffic is still end-to-end encrypted by QUIC, and you can
point `LighthouseConfig.Addr` at your own deployment.

### Network diagnostics

```ini
[NetworkConfig]
Disabled = false
Server   = stunserver2025.stunprotocol.org:3478
```

At startup the core probes an IPv4 UDP STUN server in the background and refreshes
the result every 10 minutes. The observation is exposed as a text summary
(`GetViewInfo.Network`) and a structured `NetworkDiagnostic` (mapping behaviour,
filtering behaviour, public mapped address, check time). The diagnostic socket is
separate from the QUIC socket — the mapped address it reports must **not** be
published as the node's QUIC address.

See [docs/network-diagnostics.md](docs/network-diagnostics.md) for the state
machine, measurement boundaries and test commands.

## Configuration reference

The core reads `./config/core.ini` and validates it strictly, but note that
missing identity fields are regenerated (see the warning in
[Initialize a node](#initialize-a-node)).

```ini
FirstTime = true

[KeyConfig]
PublicKey  =            ; Ed25519 public key (hex), generated by gullix-init
PrivateKey =            ; Ed25519 private key (hex), generated by gullix-init
PassKey    =            ; local IPC key; required before the gRPC server starts

[CommonConfig]
CoreGRPCAddr       = 127.0.0.1:9000
listenPort         = 5502
name               = node-a
; gullix-init writes false; turn it on after filling config/whitelist
WhiteListMode      = true
AuthApproveTimeout = 30

[LighthouseConfig]
AutoConnect = true
Addr        = scpu.top:5504

[ForwardConfig]
On          = false
ForwardPath = ./config/forward

[NetworkConfig]
Disabled = false
Server   = stunserver2025.stunprotocol.org:3478

[TunConfig]
On          = false
AutoForward = false
IPPool      = 192.168.90.0/24
Gateway     = 192.168.90.1
CopyNetWork = false
```

| Section | Key | Default | Description |
| --- | --- | --- | --- |
| `KeyConfig` | `PublicKey` / `PrivateKey` | — | Node identity, 64-char hex Ed25519; must be complete and consistent |
| `KeyConfig` | `PassKey` | — | Local control credential; required for the gRPC API |
| `CommonConfig` | `CoreGRPCAddr` | `127.0.0.1:9000` | gRPC listen address; must be a loopback address |
| `CommonConfig` | `listenPort` | `5502` | QUIC UDP port for peer traffic |
| `CommonConfig` | `name` | `null` | Unique node name used by peers and the UI |
| `CommonConfig` | `WhiteListMode` | `false` | Require a whitelist entry or interactive approval |
| `CommonConfig` | `AuthApproveTimeout` | `30` | Seconds to wait for external approval; `<= 0` uses the default |
| `CommonConfig` | `DaemonAddr` | `127.0.0.1:6700` | Reserved/legacy field; the current core listens only on `CoreGRPCAddr` |
| `LighthouseConfig` | `AutoConnect` | `true` | Connect to the lighthouse on startup |
| `LighthouseConfig` | `Addr` | `scpu.top:5504` | Lighthouse `host:port` |
| `ForwardConfig` | `On` | `false` | Enable forwarding rules |
| `ForwardConfig` | `ForwardPath` | `./config/forward` | JSON rule file; must exist when forwarding is on |
| `NetworkConfig` | `Disabled` | `false` | Disable public STUN probes |
| `NetworkConfig` | `Server` | `stunserver2025.stunprotocol.org:3478` | STUN / RFC 5780 server |
| `TunConfig` | `On` | `false` | Enable TUN mode |
| `TunConfig` | `AutoForward` | `false` | Install routes automatically for peer traffic |
| `TunConfig` | `IPPool` / `Gateway` | `192.168.90.0/24` / `192.168.90.1` | Virtual network range and gateway |
| `TunConfig` | `CopyNetWork` | `false` | Copy host network configuration into the virtual interface |
| `FirstTime` | — | `true` | Legacy flag; it does not generate credentials by itself |

Companion files (all ignored by git):

| File | Format |
| --- | --- |
| `config/whitelist` | `<pubkey> = <note>` per line, `#` comments |
| `config/peer-permissions.json` | Per-peer forwarding and TUN grants |
| `config/autoconn` | `<pubkey|host:port> = <note>` per line, tried at startup |
| `config/forward` | JSON object of forwarding servers (`name`, `notice`, `lAddr`, `proto`) |

Startup failures use typed `ConfigError` codes: `CONFIG_MISSING`, `CONFIG_READ`,
`CONFIG_PARSE`, `CONFIG_INVALID`. Error text never includes private keys.

### Peer permissions

The core reads `config/peer-permissions.json` at startup. Restart the core
after editing it. Replace the example key with a lowercase hexadecimal public
key from `config/whitelist`. A missing file or grant leaves the corresponding
permission disabled, including when `WhiteListMode = false`.

```json
{
  "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef": {
    "tun_join": true,
    "forward_dial": [
      { "network": "127.0.0.1/32", "protocol": "tcp", "port_start": 25565, "port_end": 25565 }
    ],
    "forward_listen": [
      { "network": "127.0.0.1/32", "protocol": "tcp", "port_start": 25565, "port_end": 25565 }
    ]
  }
}
```

Use numeric addresses or CIDR prefixes, `tcp`, `udp` or `any`, and inclusive
port bounds from 1 to 65535.

## gRPC API

The control plane is a local-only `CoreEngine` service. It speaks TLS with an
in-memory self-signed certificate (valid for `127.0.0.1` / `localhost`), and every
call must carry the node's `PassKey` in the `x-gullix-key` metadata entry.
Callers must present a TLS client that accepts that ephemeral certificate — the
TUI uses `InsecureSkipVerify` and relies on the `PassKey` for authentication.

| Group | RPCs |
| --- | --- |
| Status | `GetViewInfo`, `GetVersion`, `GetAllConnections`, `GetConnectionMap`, `GetCoreConfig`, `GetInfoByName`, `GetInfoByPubKey`, `GetInfoConnections`, `GetInfoForwards`, `GetInfoOnForwards`, `GetInfoNetStatus` |
| Connect | `Connect`, `DirectConnect`, `JettyConnect`, `ToPubKeyConnect`, `RelayConnect`, `AutoRelayConnect`, `ReAutoConnect`, `ReconnectInfoByName`, `DisconnectInfoByName`, `RemoveInfoByName` |
| Forward | `SetNewForward`, `StartForwardByName`, `StopOnForwardServer`, `DeleteForward`, `GetOnForwardServers` |
| Security | `AddWhitelistPubKey`, `BindConnectEvent` (bidirectional approval stream) |
| TUN & lifecycle | `StartTunMode`, `CloseCore`, `RestartEngine` |
| Streams | `SubscribeConnect`, `SubscribeForward`, `SubscribeCurrentSpeed`, `SubscribeCoreMsg` |

Example with `grpcurl`:

```bash
grpcurl -insecure \
  -H 'x-gullix-key: <PassKey>' \
  -d '{"Target":"3f1c9a...e7"}' \
  127.0.0.1:9000 JettyNat.CoreEngine/Connect
```

## Deploy on Linux

```bash
# Build on the target host (or cross-compile with matching GOARCH)
go build -trimpath -ldflags "-s -w" -o gullix-core .
go build -trimpath -ldflags "-s -w" -o gullix-init ./cmd/gullix-init

# Deploy: gullix-core, gullix-init, scripts/gullix-linux.sh and config/
bash scripts/gullix-linux.sh --init-only --name node-a --port 5502
bash scripts/gullix-linux.sh          # foreground; execs the core
```

The launcher `cd`s into the installation directory, creates `logs/` and `tmp/`,
checks file permissions (config `0700`, secrets `0600`) and then `exec`s the
core, so systemd signals reach the Go process directly.

```ini
# /etc/systemd/system/gullix-core.service
[Unit]
Description=Gullix-core NAT traversal engine
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=gullix
Group=gullix
WorkingDirectory=/opt/gullix
ExecStart=/usr/bin/bash /opt/gullix/scripts/gullix-linux.sh
Restart=on-failure
RestartSec=5

[Install]
WantedBy=multi-user.target
```

Operational checklist:

- Open only `UDP <listenPort>` in the firewall; never expose `127.0.0.1:9000`.
- For TUN mode add `AmbientCapabilities=CAP_NET_ADMIN` (or run as root) and make
  sure `/dev/net/tun` exists.
- Do not use the development `config/core.ini` from this repository; it contains
  a real identity.
- Back up `config/core.ini` securely and restore it before starting on a new
  host — a new identity invalidates existing authorizations.

See [docs/initialization.md](docs/initialization.md) for the initialization
contract and error codes.

## Supported platforms

| Target | Status |
| --- | --- |
| Linux amd64 | Release target |
| Linux armv7 (`GOARM=7`) | Release target |
| Windows amd64 | Release target |
| Other Go targets | Best effort; TUN needs a platform implementation |

TUN mode on Windows needs `wintun.dll` beside the executable and an elevated
process. Linux TUN needs `/dev/net/tun` and `CAP_NET_ADMIN`.

## Development and release

```bash
go build ./...
go vet ./jetty_nat/... ./engine/... ./tui/... ./load/...
go test -race ./jetty_nat/... ./engine/... ./tui/...
```

CI runs build and tests on every push and pull request to `main`
(`.github/workflows/go.yml`).

Release engineering now runs in GitHub Actions. Every push to `main` gets its
own version (`v<Base>-dev.<run_number>+g<sha>`) and is published as a
pre-release; pushing a `v1.2.3` tag publishes a stable release, and a snapshot
tag such as `v0.26.12aw` publishes a pre-release snapshot. `scripts/version.sh`
is the single implementation of that rule and the resolved value is injected
with `-ldflags`, so `gullix-core --version`, the startup log and the TUI status
bar all report the same string. Archives are built for `linux-amd64`,
`linux-armv7` and `windows-amd64` with SHA-256 checksums.
Full details: [docs/versioning.md](docs/versioning.md).

## Security notes

- **The identity is the credential.** `config/core.ini` holds the Ed25519 private
  key and the local `PassKey`. Treat it like an SSH host key: `0600`, backed up,
  never committed, never shipped in a release artifact.
- **Keep the control plane local.** `CoreGRPCAddr` must be a loopback address;
  exposing the gRPC port would put the `PassKey` authentication surface on the
  network (still TLS-protected, but not intended for remote use).
- **Whitelist is fail-closed once enabled.** `WhiteListMode = true` with an empty
  whitelist denies everyone; unknown peers are only admitted through an explicit
  approval decision. The initializer writes `false`, so enable it deliberately.
- **Signature first, policy second.** The challenge-response signature is always
  verified before the whitelist or approval logic runs, so a peer cannot spoof an
  authorized public key.
- **Back up before you restore.** The loader regenerates missing identity fields;
  starting from a partial backup silently creates a new identity instead of
  failing.
- **Diagnostics are observations, not guarantees.** The STUN mapped address
  belongs to a separate diagnostic socket and must not be published as the QUIC
  address. Multi-layer NAT, VPNs, containers and proxies can still defeat hole
  punching; that is what relay fallback exists for.

Report security issues through GitHub's private security advisory on this
repository rather than a public issue.

## Documentation

| Document | Contents |
| --- | --- |
| [docs/initialization.md](docs/initialization.md) | Initialization/restore design, config error contract, current compatibility boundaries |
| [docs/network-diagnostics.md](docs/network-diagnostics.md) | STUN/RFC 5780 implementation, states, measurement boundaries, verification commands |
| [docs/versioning.md](docs/versioning.md) | Version scheme, GitHub release flow, artifact naming |
| [config/core.ini.example](config/core.ini.example) | Annotated configuration template |

## License

Gullix-core is licensed under the **GNU Affero General Public License v3.0 or
later** (AGPL-3.0-or-later). See [LICENSE](LICENSE) for the full text.

```text
Copyright (C) 2026  X140J

This program is free software: you can redistribute it and/or modify
it under the terms of the GNU Affero General Public License as published by
the Free Software Foundation, either version 3 of the License, or
(at your option) any later version.
```

Because this is the AGPL, running a modified version as a network service counts
as distribution: you must offer the corresponding source to the users of that
service (AGPL section 13). Source files carry the license notice; the
`protoc`-generated `*.pb.go` files are produced from the AGPL-licensed `.proto`
files and fall under the same license. Third-party dependencies keep their own
licenses — see `go.sum` and each module's repository.
