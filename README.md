# churro

Warm, fried, lightweight P2P file transfer CLI (`churro` and `churro-relay`) designed for fast LAN transfers over a relay host, with `-o` output path overrides and `.part` resume support.

## Building

Requires Go (tested with Go 1.27.5). Build both binaries from the repository root:

```bash
mkdir -p ./bin
go build -o ./bin/churro ./cmd/churro
go build -o ./bin/churro-relay ./cmd/churro-relay

```

Verify the CLI:

```bash
./bin/churro -h

```

## Quick Start (Relay on LAN)

1. Start the relay on a reachable interface (standardizing on `9019` for LAN tests):

```bash
./bin/churro-relay -addr 0.0.0.0:9019

```

2. Send a file from the sender machine:

```bash
./bin/churro send -relay <relay-ip>:9019 ./test.bin

```

3. Receive it on the target machine (optionally into a custom directory with `-o`):

```bash
./bin/churro get -relay <relay-ip>:9019 -o ./out-test <code>

```

## Flags & Configuration

* **`-relay <host:port>`**: Overrides the relay server address for a single `send` or `get` run.
* **`-o <dir>`**: Sets the output directory for `get`, taking precedence over any configured output path.
* **Config file**: `~/.config/churro/config.json` (explicit CLI flags override saved config values).
* **Partial downloads (`.part`)**: Interrupted `get` transfers leave a `.part` file in the target directory so a subsequent transfer can resume from the existing offset and clean up the `.part` file on completion.

## Cross-Platform & LAN Notes

* **Linux**: Best default relay host for multi-OS test matrices. If a host firewall is active, allow TCP `9019` (`ufw allow 9019/tcp` or `firewall-cmd --add-port=9019/tcp --permanent`).
* **Windows**: Set the active LAN network profile to **Private** and allow `churro` / `churro-relay` through Windows Defender Firewall if inbound handshakes stall.
* **macOS**: Use native `route -n get` / `arp -n` / `sudo arp -d <ip>` when debugging neighbor entries (macOS does not ship Linux's `ip` command). If you see intermittent `no route to host` errors in an IDE/embedded terminal, verify with `nc -zv -w 2 <relay-ip> 9019` and compare against a standard system terminal (`Terminal.app` / `zsh`).
