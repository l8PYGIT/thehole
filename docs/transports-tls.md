# Transports, TLS & Anti-DPI

Zurvan layers pluggable transports, post-quantum TLS 1.3, browser fingerprint impersonation, and wire-level masking cleanly underneath any stream or datagram protocol.

---

## Post-Quantum TLS & uTLS Fingerprints (`zurvan-tls`)

- **Crypto Backend**: `rustls` + `aws-lc-rs` with hardware AES-NI / SHA-NI / AVX2 / ARMv8 Crypto acceleration.
- **Post-Quantum Key Exchange**: `X25519MLKEM768` hybrid key exchange enabled by default on TLS 1.3.
- **Browser uTLS Impersonation**: Pure-Rust Chrome 131+, Firefox, and Safari ClientHello profiles featuring GREASE, ECH GREASE, ALPS, PSK session resumption, and matching JA3 / JA4 / Akamai HTTP/2 frame fingerprints.
- **Encrypted Client Hello (ECH)**: Native ECH config support to hide SNI on TLS 1.3 handshakes.

---

## REALITY

REALITY eliminates server TLS certificates and active-probing fingerprints by borrowing a real target website's TLS 1.3 identity and transparently forwarding unauthorized probes to `dest`:

```toml
[inbounds.tls]
enabled = true

[inbounds.tls.reality]
enabled = true
handshake_server = "www.example.com"
handshake_port = 443
server_names = ["www.example.com"]
private_key = "<x25519-private-key>"
short_ids = ["a1b2c3d4"]
```

Verify candidate targets before deploying:

```bash
zurvan reality-check www.example.com:443
```

---

## Stream & CDN Transports (`zurvan-transport`)

| Transport | Config `type` | Highlights |
| :--- | :--- | :--- |
| **XHTTP** | `xhttp` | Split-IP over HTTP/2 with `stream-up` or `packet-up`. Standalone XHTTP also supports `stream-one`. |
| **WebSocket** | `ws` | RFC 6455 with 0-RTT `max_early_data` (`Sec-WebSocket-Protocol` / `?ed=2048`) |
| **HTTPUpgrade** | `httpupgrade` | Lightweight `Upgrade: websocket` framing without WS frame overhead |
| **gRPC** | `grpc` | HTTP/2 Gun protobuf framing (`service_name`, multi-mode) compatible with Xray-core |
| **mKCP** | `mkcp` | UDP ARQ transport with optional header obfuscation |
| **Meek** | `meek` | Stateless HTTP polling transport for restrictive networks |
| **HTTP Header** | `http-header` | Custom HTTP/1.1 request/response header obfuscation |

---

## Multiplexing (`sing-mux` v1)

Zurvan supports `sing-mux` v1 (`smux`, `yamux`, and `h2mux`) with optional padding and Brutal congestion signaling to multiplex many TCP/UDP streams over fewer TLS/transport connections.

---

## QUIC & Brutal Congestion Control

`quinn`-powered QUIC (used by Hysteria 2, TUIC v5, MASQUE, and DoQ/DoH3) includes:

- **UDP GSO / GRO** batching on Linux for high throughput at low CPU cost
- **Brutal** bandwidth-paced congestion control for high-loss links
- **Live connection migration** across Wi-Fi / cellular network changes

---

## FinalMask (Wire-Level Evasion)

`finalmask` wraps raw TCP or UDP sockets for active DPI resistance:

- **TCP ClientHello Fragmentation** (also accessible via `zurvan run --fragment`) splits initial TLS records across small randomized segments with configurable inter-segment jitter.
- **UDP Wire Masking** obfuscates packet length and initial bytes (including Salamander and AmneziaWG-style junk packets).

## Split XHTTP over HTTP/2

Independent leg settings are available in the development build. See the [paired upgrade checklist](../RELEASE.md#unreleased-split-ip).

A VLESS outbound can select a second endpoint for the download GET. Keep one session ID and one upload mode (`stream-up` or `packet-up`). Add the following tables to a VLESS outbound with verified TLS configured on the upload endpoint.

```toml
[outbounds.transport]
type = "xhttp"
mode = "stream-up"
path = "/send"
host = "up.example.org"
x_padding_bytes = "150-900"

[outbounds.transport.xmux]
max_connections = 1
c_max_reuse_times = "64-128"
h_max_request_times = "600-900"
h_max_reusable_secs = "1200-2400"

[outbounds.transport.download_settings]
server = "192.0.2.11"
server_port = 8443
host = "down.example.org"
path = "/receive"
x_padding_bytes = "150-900"

[outbounds.transport.download_settings.xmux]
max_concurrency = "4-8"
c_max_reuse_times = "32-64"
h_max_request_times = "400-700"
h_max_reusable_secs = "900-1800"

[outbounds.transport.download_settings.tls]
enabled = true
server_name = "down.example.org"
alpn = ["h2"]
```

Download defaults to the upload port, path and TLS settings when those fields are absent. Supply the complete download TLS table to select a different identity. For REALITY include its client-side `tls.reality` table with the public key and short ID on the corresponding endpoint. Server private keys belong only on the node that terminates that connection.

### Client option mapping

Use the same names for each leg within a format. The TOML roots are `outbounds.transport` and its `download_settings` table. In Xray JSON use `streamSettings.xhttpSettings` and its `downloadSettings.xhttpSettings` object. The limits below describe the native client.

| TOML | Xray JSON | Effect on one leg |
| --- | --- | --- |
| `xmux.max_connections` | `xmux.maxConnections` | Caps the number of pooled HTTP/2 connections. |
| `xmux.max_concurrency` | `xmux.maxConcurrency` | Limits simultaneous active leases on one connection. |
| `xmux.c_max_reuse_times` | `xmux.cMaxReuseTimes` | Retires a connection from the pool after this many leases. |
| `xmux.h_max_request_times` | `xmux.hMaxRequestTimes` | Limits HTTP requests per connection. A single packet upload can use several POSTs. |
| `xmux.h_max_reusable_secs` | `xmux.hMaxReusableSecs` | Limits the age in seconds for accepting new requests. |
| `x_padding_bytes` | `xPaddingBytes` | Sets the client request padding length in bytes, from 1 through 4096. |

Use a positive integer or an ordered range such as `"64-128"`. Use only one positive connection or concurrency cap per leg in Gozar. A zero native XMUX limit leaves that dimension uncapped. Leave generic Mux off. Each endpoint has a separate pool. The server does not require the client to choose a particular padding length.

### Managed nodes

With managed `xhttp-pair`, the download node listens on its own `inbounds.transport.path`. Its optional `inbounds.transport.peer.path` selects the upload node's path for authenticated forwarding. A missing peer path uses the local path. Upgrade the download node before configuring different paths. Only the upload node authenticates the end user and records application bytes.
