# Contributing to thehole

Thank you for contributing to **thehole**. Every bug report, interoperability fix, benchmark, and pull request helps push the core forward.

---

## Development Setup

### Prerequisites

- **Rust `1.90+`** (Edition 2024; see `rust-toolchain.toml`)
- **CMake** (required for `aws-lc-rs`)
- **Go `1.27+`** (to test and build `packaging/reality` worker)
- **Platform extras** (optional, for cross-compilation / release builds):
  - Linux static musl: `musl-tools`
  - Windows `x86_64`: `nasm`
  - Android (`arm64-v8a`, `armeabi-v7a`): Android NDK (API 24+)

### Building & Testing Locally

```bash
git clone https://github.com/theholecore/thehole.git
cd thehole

cargo build --workspace
cargo test --workspace --all-targets
```

---

## Workspace Architecture

| Crate | Responsibility |
| :--- | :--- |
| `zurvan-common` | Core traits, cancellation tree, connection tracker, bounded slab pool, zero-alloc relay |
| `zurvan-config` | TOML/JSON/YAML schema, validator, secret redaction, compat importers, share URI codecs |
| `zurvan-net` | Socket factory, Happy Eyeballs v2, Linux `splice`/`kTLS`/`io_uring`/`TPROXY`, loop prevention |
| `zurvan-crypto` | AEAD, X25519, ML-KEM-768, BLAKE3, replay filter, hardware capability checks |
| `zurvan-tls` | Post-quantum TLS 1.3 (`rustls`/`aws-lc-rs`), ECH, browser JA3/JA4/H2 fingerprints, REALITY worker IPC |
| `zurvan-dns` | Split-DNS router (`DoH`/`DoT`/`DoQ`/`DoH3`/`UDP`/`TCP`), `moka` SWR cache, FakeIP |
| `zurvan-route` | Multi-protocol sniffer, cross-platform process lookup, trie router, mmap `.zrs` rule-sets |
| `zurvan-transport` | XHTTP, WebSocket, HTTPUpgrade, gRPC, mKCP, Meek, `sing-mux` v1, QUIC/Brutal, FinalMask |
| `zurvan-proto` | VLESS/Vision/PQ/XUDP, VMess, Trojan, SS-2022, AnyTLS, ShadowTLS, Hy2, TUIC, WG/AWG, DNS Tunnels |
| `zurvan-tun` | Native TUN (Linux, Wintun, Darwin `utun`, Android `VpnService`), userspace L3→L4 stack |
| `zurvan-core` | Outbound groups, chaining, circuit breakers, OS System Proxy, `arc-swap` hot reload, ledger meter |
| `zurvan-api` | Clash-compatible REST/WS API, live user/billing API, Prometheus `/metrics` |
| `zurvan-ffi` | C ABI & mobile SDK (`libzurvan_ffi.so`, `zurvan.h`, `--features mobile`) |
| `zurvan-cli` | Unified `zurvan` CLI binary (`full` and `lite` profiles) |

---

## Engineering Standards & Runtime Invariants

- **Strict Rust Safety**: Workspace enforces **Rust Edition 2024** with:
  - `unsafe_code = "deny"` (only scoped to explicit OS/FFI boundaries where unavoidable)
  - `unwrap_used = "deny"`, `expect_used = "deny"`, `panic = "deny"`
  - `todo = "deny"`, `unimplemented = "deny"`, `dbg_macro = "deny"`
  - `unused_must_use = "deny"`
- **Performance & Memory Invariants**:
  - Preserve **0 steady-state heap allocations** on the hot relay path (`cargo test -p zurvan-common --test zero_alloc_relay`).
  - Preserve **0 leaked sessions** on abrupt cancellation and **0 dropped active sessions** during wait-free `arc-swap` reloads.
- **Cross-Platform Hygiene**: Guard OS-specific code cleanly with `#[cfg(target_os = "...")]` so Linux, Windows, macOS, and Android builds stay green.

---

## Required Checks Before Opening a PR

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace --all-targets
(cd packaging/reality && go test ./... && go vet ./...)
```

---

## Pull Request & Commit Guidelines

1. Fork the repository and create a focused branch from `codex/worker-ingress` (or `master` for baseline fixes).
2. Use **Conventional Commits** (`feat(scope): ...`, `fix(scope): ...`, `perf(scope): ...`, `refactor(scope): ...`, `docs: ...`).
3. Keep PRs focused on a single protocol, transport, bug fix, or optimization.
4. Add unit or interoperability tests covering new protocol behaviors, wire framing, or edge cases.

---

## Reporting Bugs

Open a GitHub issue using the bug report template and include:
- Output of `zurvan doctor`
- Redacted configuration via `zurvan check -c config.toml --dump-redacted`
- OS, architecture, peer core/client version (e.g. Xray, sing-box, Mihomo), and minimal reproduction steps

---

## Security Disclosures

Do **not** report security vulnerabilities in public issues. Follow [SECURITY.md](SECURITY.md) and submit private reports via [GitHub Security Advisories](https://github.com/theholecore/thehole/security/advisories/new).

---

## License

By contributing to `thehole`, you agree that your contributions will be licensed under the **GNU Affero General Public License v3.0 (AGPL-3.0)** (see [LICENSE](LICENSE)).
