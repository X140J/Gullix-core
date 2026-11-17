# Gullix-core

## Linux initialization and startup

Build both binaries **on the target Linux host** (Go 1.27 or newer):

```bash
go build -o gullix-init ./cmd/gullix-init
go build -o gullix-core .
```

Or cross-build from another machine with matching `GOARCH` (for example,
`GOOS=linux GOARCH=arm GOARM=7 CGO_ENABLED=0 go build -o gullix-core .`).
Deploy the two binaries, `scripts/gullix-linux.sh`, and the repository's
`config/` directory together. Do not deploy the development `config/core.ini`:
it contains an existing identity and must never be shared. The initializer
creates fresh Ed25519 keys and a local IPC PassKey for each node.

```bash
# Run as the dedicated service user, from any working directory.
bash scripts/gullix-linux.sh --init-only --name node-a --port 5502
bash scripts/gullix-linux.sh
```

Without `--init-only`, the first command initializes and starts immediately.
When run interactively without a config file, the script prompts for a node
name. Non-interactive startup without a config file requires `--name`; later
starts require no arguments. Existing identities are never overwritten.
The core uses relative paths, so the launcher switches to the installation
directory before execution and creates `logs/` and `tmp/` for runtime data.
The service user needs write access to these directories and `config/` (runtime
config updates); `config/` must be mode `0700`, and `core.ini` and any
`whitelist` must be `0600`. Fix permissions and ownership explicitly before
starting an existing installation. Back up `config/core.ini` securely; losing
the private key changes this node's identity. The current `LoadConfig` can
generate missing credentials in an existing INI, so do not start from the
example or from an incomplete restored identity.

The initial INI keeps local gRPC bound to `127.0.0.1:9000`, QUIC UDP on the
selected port, and TUN and forwarding disabled. The whitelist lives in
`config/whitelist` (not `[whitelist]` in the INI). To enable `WhiteListMode`,
add authorized public keys to that file first; an empty list denies everyone.
If enabling forwarding, create the JSON file specified by `ForwardPath` first.
If enabling TUN, install `iproute2` and provision `/dev/net/tun` and the
necessary network privileges; changing `/etc/hosts` also requires permission.
For systemd use `ExecStart=/usr/bin/bash /path/to/install/scripts/gullix-linux.sh` with a
dedicated `User=` and `WorkingDirectory=/path/to/install`, after explicit
initialization. The launcher runs in the foreground and `exec`s the core, so
systemd signals reach the Go process directly. Open the chosen UDP port in the
firewall; do not expose the local gRPC control port.
