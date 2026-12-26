<p align="center">
  <a href="https://github.com/theholecore/thehole">
    <img src=".github/assets/banner.png" alt="thehole — Memory-Safe Rust Proxy Core" width="100%">
  </a>
</p>

<h1 align="center">thehole</h1>

<p align="center">
  <strong>Memory-Safe, Zero-Allocation Rust Universal Proxy Core for <a href="https://github.com/theholecore/gozar">Gozar</a></strong>
</p>

<p align="center">
  <a href="https://github.com/theholecore/thehole/releases/tag/v0.2.0">
    <img src="https://img.shields.io/github/v/release/theholecore/thehole?style=flat-square&color=007BB5&label=release" alt="Latest Release">
  </a>
  <a href="https://github.com/theholecore/thehole/actions/workflows/rustops.yml">
    <img src="https://img.shields.io/github/actions/workflow/status/theholecore/thehole/rustops.yml?branch=master&style=flat-square&label=ci" alt="RustOps CI">
  </a>
  <a href="https://theholecore.github.io">
    <img src="https://img.shields.io/badge/docs-theholecore.github.io-007BB5?style=flat-square" alt="Official Documentation">
  </a>
  <a href="LICENSE">
    <img src="https://img.shields.io/github/license/theholecore/thehole?style=flat-square&color=6E6E6E" alt="AGPL-3.0 License">
  </a>
  <a href="https://www.rust-lang.org">
    <img src="https://img.shields.io/badge/rust-edition%202024-F08700?style=flat-square&logo=rust&logoColor=white" alt="Rust Edition 2024">
  </a>
  <a href="#cross-platform-support">
    <img src="https://img.shields.io/badge/platforms-Linux%20%7C%20Windows%20%7C%20macOS%20%7C%20Android-6E6E6E?style=flat-square" alt="Platforms">
  </a>
  <a href="https://github.com/theholecore/gozar">
    <img src="https://img.shields.io/badge/panel-Gozar%20v0.3.0-007BB5?style=flat-square" alt="Paired Panel">
  </a>
  <a href="https://github.com/theholecore/thehole/stargazers">
    <img src="https://img.shields.io/github/stars/theholecore/thehole?style=flat-square&color=6E6E6E" alt="GitHub Stars">
  </a>
</p>

<p align="center">
  <strong>English</strong> · <a href="README-fa.md">فارسی</a> · <a href="https://theholecore.github.io">Website &amp; Docs</a> · <a href="https://github.com/theholecore/thehole/releases">Releases</a>
</p>

---

## Table of Contents

- [Overview](#overview)
- [Data-Plane Architecture](#data-plane-architecture)
- [Protocol &amp; Transport Matrix](#protocol--transport-matrix)
- [Managed Mode, REALITY Worker &amp; Split-IP](#managed-mode-reality-worker--split-ip)
- [Cross-Platform Support](#cross-platform-support)
- [Build and Verify](#build-and-verify)
- [Documentation](#documentation)
- [Security &amp; Contributing](#security--contributing)
- [License &amp; Attribution](#license--attribution)

---

## Overview

**thehole** is a memory-safe, cross-platform proxy core engineered in **Rust (Edition 2024)** as the paired data plane for [**Gozar**](https://github.com/theholecore/gozar). It combines a bounded zero-allocation slab relay engine, Linux kernel offloads (`splice`, `kTLS`, `io_uring`), memory-mapped `.zrs` zero-copy rule-sets, a crash-safe SQLite enforcement ledger (`THEHOLE_LEDGER`), an isolated XTLS **REALITY** worker (`thehole-reality`), and wait-free `arc-swap` hot reloads.

---

## Data-Plane Architecture

```mermaid
flowchart LR
    C["Clients / TUN / TPROXY / SOCKS5 / HTTP"] --> SN["Sniffer (TLS / QUIC / HTTP / DNS)"]
    SN --> RT["Zero-Copy Router (mmap .zrs + Tries)"]
    RT --> OB["Outbounds (Selector / URLTest / Fallback / LB)"]
    OB --> TR["Protocols &amp; Transports (VLESS+REALITY / XHTTP / Hy2 / TUIC / WG)"]
    TR --> RL["Zero-Alloc Slab Relay (Linux splice(2) Fast Path)"]
    LD[("THEHOLE_LEDGER (SQLite)")] -.->|"Atomic Quota &amp; Lease Check"| TR
```

---

## Protocol &amp; Transport Matrix

| Category | Supported Implementations |
| :--- | :--- |
| **TCP &amp; Anti-DPI** | VLESS v0 (`xtls-rprx-vision`, `mlkem768x25519plus` 0-RTT), VMess AEAD, Trojan, Shadowsocks 2022 (SIP022/023), AnyTLS, ShadowTLS v3, NaiveProxy, SSH, Mieru |
| **UDP &amp; QUIC** | Hysteria 1 &amp; 2 (Salamander + port hopping), TUIC v5 (0-RTT), WireGuard / Cloudflare WARP, MASQUE, XUDP GlobalID relay |
| **Transports &amp; Masks** | XHTTP (`auto`, `packet-up`, `stream-up`, `stream-one`, Split-IP `xhttp-pair`), WebSocket (0-RTT &amp; `worker-ws`), HTTPUpgrade, gRPC, mKCP, Meek, `sing-mux` v1, FinalMask (TCP fragment/merge/borrow/sudoku &amp; UDP masks) |
| **TLS &amp; Camouflage** | Post-quantum TLS 1.3 (`rustls` + `aws-lc-rs`, `X25519MLKEM768`), ECH, browser uTLS JA3/JA4/H2 fingerprints, pinned XTLS **REALITY** sibling worker (`thehole-reality`) |
| **Tunnel &amp; Recovery** | DNS Tunnel suite, Reverse tunnel primitives, No-response fallback with initial-packet replay, Observatory probing, circuit breakers |

---

## Managed Mode, REALITY Worker &amp; Split-IP

- **Managed SQLite Ledger (`THEHOLE_LEDGER`):** Reserving quota before forwarding and confirming accepted bytes after write ensures crash-safe accounting. Unsettled bytes stay separate from confirmed usage. Policy succession is tracked per node and fails closed on replay or divergence.
- **Official REALITY Worker (`thehole-reality`):** Build with Go 1.27 via `bash packaging/reality/build.sh` before packaging. The core passes accepted raw TCP connections over a private Unix socket with zero extra listening ports.
- **[XHTTP Split-IP](docs/transports-tls.md#split-xhttp-over-http2)** uses authenticated HTTP/2 between nodes. The development build adds separate endpoint identities, paths, XMUX pools and padding. See the [Gozar setup guide](https://github.com/theholecore/gozar/blob/master/docs/split-ip.md).
- **Cloudflare Worker over WSS:** Optional `worker-ws` transport authenticating the relay with `THEHOLE_WORKER_TOKEN`. See [Gozar worker/README.md](https://github.com/theholecore/gozar/blob/master/worker/README.md).
- **Paired Release:** Download [`v0.2.0`](https://github.com/theholecore/thehole/releases/tag/v0.2.0) for Linux x86_64 and read [RELEASE.md](RELEASE.md) for qualification scope and recovery instructions.

---

## Cross-Platform Support

| Capability | Linux (`x86_64` / `aarch64`) | Windows (`x86_64` / `aarch64`) | macOS (`aarch64` / `x86_64`) | Android (`arm64-v8a` / `armeabi-v7a` / `x86_64`) |
| :--- | :--- | :--- | :--- | :--- |
| **SOCKS5 / HTTP / Mixed** | `epoll` | `IOCP` | `kqueue` | `epoll` / `libzurvan.so` |
| **Full-System TUN** | `/dev/net/tun` | Wintun | Darwin `utun` | `VpnService` FD handoff |
| **System Proxy** | GNOME / KDE | WinINet | `networksetup` | `VpnService` |
| **Loop Prevention** | `SO_MARK` | `IP_UNICAST_IF` | `IP_BOUND_IF` | `VpnService.protect(fd)` |
| **Process Routing** | `/proc` | IP Helper API | `libproc` | `ProcessLookupHook` / UID |

---

## Build and Verify

```bash
export CARGO_PROFILE_RELEASE_LTO=thin CARGO_PROFILE_RELEASE_CODEGEN_UNITS=8
cargo build --locked --release -p zurvan-cli
(cd packaging/reality && go test ./... && go vet ./...)
bash packaging/reality/build.sh
cargo test --locked -p zurvan-core -p zurvan-api -p zurvan-config -p zurvan-common -p zurvan-transport -p zurvan-tls --lib
cargo test --locked -p zurvan-core --test runtime_parity_e2e live_user_hot_add_billing_and_removal_on_vless_inbound
bash packaging/package-release.sh
```

Run the paired loopback test from the sibling `gozar` checkout:

```bash
unshare --user --map-root-user --net bash -c \
  'ip link set lo up && python3 -u tests/lifecycle.py target/release ../thehole/target/release/zurvan'
```

---

## Documentation

Full bilingual documentation is hosted at **[https://theholecore.github.io](https://theholecore.github.io)** ([فارسی](https://theholecore.github.io/fa/)).

| Document | Description |
| :--- | :--- |
| [theholecore.github.io](https://theholecore.github.io) | Official homepage and bilingual (English / Persian RTL) documentation portal |
| [RUSTOPS.md](RUSTOPS.md) | Container image builds, private networking, and RustOps stack deployment |
| [RELEASE.md](RELEASE.md) | Managed ledger setup, accounting recovery, REALITY worker, and qualification limits |
| [docs/architecture.md](docs/architecture.md) | Workspace crate architecture and data-plane invariants |
| [docs/protocols.md](docs/protocols.md) | Supported protocols and configuration notes |
| [docs/transports-tls.md](docs/transports-tls.md) | XHTTP, WebSocket, QUIC, TLS, REALITY, and FinalMask |
| [docs/routing-dns.md](docs/routing-dns.md) | `.zrs` rule-sets, sniffing, and Split-DNS / FakeIP |
| [docs/api-reference.md](docs/api-reference.md) | REST, Clash, WebSocket, and management API |
| [docs/ffi-mobile-sdk.md](docs/ffi-mobile-sdk.md) | C ABI and Android/iOS mobile SDK |

---

## Security &amp; Contributing

- **Security Policy:** Report vulnerabilities privately via [GitHub Security Advisories](https://github.com/theholecore/thehole/security/advisories/new). See [SECURITY.md](SECURITY.md) for the workspace `unsafe_code` audit scope.
- **Contributing:** Read [CONTRIBUTING.md](CONTRIBUTING.md) and [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md).

---

## License &amp; Attribution

Licensed under the **GNU Affero General Public License v3.0** ([LICENSE](LICENSE)).

`thehole` is a public fork of [Zurvan](https://github.com/Zurvan-Core/Zurvan) maintained for [Gozar](https://github.com/theholecore/gozar), modified under AGPL-3.0.
