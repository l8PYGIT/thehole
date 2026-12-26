<div dir="rtl">

<p align="center">
  <a href="https://github.com/theholecore/thehole">
    <img src=".github/assets/banner.png" alt="thehole — هسته پراکسی Rust" width="100%">
  </a>
</p>

<h1 align="center">thehole</h1>

<p align="center">
  <strong>هسته پراکسی جامع، memory-safe و zero-allocation به زبان Rust برای پنل <a href="https://github.com/theholecore/gozar">گذر (Gozar)</a></strong>
</p>

<p align="center" dir="ltr">
  <a href="https://github.com/theholecore/thehole/releases/tag/v0.2.0">
    <img src="https://img.shields.io/github/v/release/theholecore/thehole?style=flat-square&color=007BB5&label=release" alt="Latest Release">
  </a>
  <a href="https://github.com/theholecore/thehole/actions/workflows/rustops.yml">
    <img src="https://img.shields.io/github/actions/workflow/status/theholecore/thehole/rustops.yml?branch=master&style=flat-square&label=ci" alt="RustOps CI">
  </a>
  <a href="https://theholecore.github.io/fa/">
    <img src="https://img.shields.io/badge/docs-theholecore.github.io-007BB5?style=flat-square" alt="Official Documentation">
  </a>
  <a href="LICENSE">
    <img src="https://img.shields.io/github/license/theholecore/thehole?style=flat-square&color=6E6E6E" alt="AGPL-3.0 License">
  </a>
  <a href="https://www.rust-lang.org">
    <img src="https://img.shields.io/badge/rust-edition%202024-F08700?style=flat-square&logo=rust&logoColor=white" alt="Rust Edition 2024">
  </a>
  <a href="#پشتیبانی-چندپلتفرمی">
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
  <a href="README.md">English</a> · <strong>فارسی</strong> · <a href="https://theholecore.github.io/fa/">وب‌سایت و مستندات</a> · <a href="https://github.com/theholecore/thehole/releases">انتشارها</a>
</p>

---

## معرفی

**`thehole`** یک هسته پراکسی چندپلتفرمی و memory-safe نوشته‌شده با **Rust (Edition 2024)** است که به عنوان لایه اجرایی (Data Plane) پنل [**گذر (Gozar)**](https://github.com/theholecore/gozar) کار می‌کند. این هسته موتور رله با تخصیص حافظه صفر، شتاب‌دهنده‌های کرنل لینوکس (`splice`، `kTLS`، `io_uring`)، مجموعه قوانین `mmap`‌شده `.zrs`، دفتر کل ضدکرش SQLite (`THEHOLE_LEDGER`)، ورکر ایزوله XTLS **REALITY** و hot-reload بدون توقف با `arc-swap` را یکجا فراهم می‌کند.

---

## معماری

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

## ماتریس پروتکل‌ها و ترنسپورت‌ها

| دسته | قابلیت‌ها |
| :--- | :--- |
| **TCP و ضد-DPI** | `VLESS v0` (`xtls-rprx-vision`، `mlkem768x25519plus` 0-RTT)، `VMess AEAD`، `Trojan`، `Shadowsocks 2022`، `AnyTLS`، `ShadowTLS v3`، `NaiveProxy`، `SSH`، `Mieru` |
| **UDP و QUIC** | `Hysteria 1/2` (Salamander و Port Hopping)، `TUIC v5` (0-RTT)، `WireGuard` / Cloudflare WARP، `MASQUE`، رله `XUDP` |
| **ترنسپورت و ماسک** | `XHTTP` (`auto`، `packet-up`، `stream-up`، `stream-one` و Split-IP `xhttp-pair`)، `WebSocket` (0-RTT و `worker-ws`)، `HTTPUpgrade`، `gRPC`، `mKCP`، `Meek`، `sing-mux v1`، `FinalMask` |
| **TLS و استتار** | TLS 1.3 پساکوانتومی (`rustls` + `aws-lc-rs` + `X25519MLKEM768`)، `ECH`، اثرانگشت مرورگر uTLS، ورکر ایزوله **REALITY** (`thehole-reality`) |
| **تانل و پایداری** | تونل‌های DNS، ابزارهای Reverse Tunnel، `no_response_fallback` با replay بسته اول، `observatory` و circuit breaker |

---

## Split-IP در ساخت توسعه

در [مرجع XHTTP روی HTTP/2](docs/transports-tls.md#split-xhttp-over-http2) نمونهٔ TOML و معادل گزینه‌های XMUX و پدینگ در Xray JSON آمده است. تنظیم مستقل هویت و مسیر دو نود در ساخت محلی آزمایش شده است. پیش از فعال‌سازی، [مراحل ارتقای هماهنگ](RELEASE.md#unreleased-split-ip) را بررسی کنید.

## پشتیبانی چندپلتفرمی

| قابلیت | Linux | Windows | macOS | Android |
| :--- | :--- | :--- | :--- | :--- |
| **SOCKS5 / HTTP / Mixed** | `epoll` | `IOCP` | `kqueue` | `epoll` / `libzurvan.so` |
| **TUN سیستمی** | `/dev/net/tun` | Wintun | Darwin `utun` | `VpnService` |
| **System Proxy** | GNOME / KDE | WinINet | `networksetup` | `VpnService` |
| **جلوگیری از لوپ** | `SO_MARK` | `IP_UNICAST_IF` | `IP_BOUND_IF` | `protect(fd)` |

---

## ساخت و راستی‌آزمایی

<div dir="ltr">

```bash
export CARGO_PROFILE_RELEASE_LTO=thin CARGO_PROFILE_RELEASE_CODEGEN_UNITS=8
cargo build --locked --release -p zurvan-cli
(cd packaging/reality && go test ./... && go vet ./...)
bash packaging/reality/build.sh
cargo test --locked -p zurvan-core -p zurvan-api -p zurvan-config -p zurvan-common -p zurvan-transport -p zurvan-tls --lib
bash packaging/package-release.sh
```

</div>

برای مطالعه مستندات کامل دوزبانه به **[https://theholecore.github.io/fa/](https://theholecore.github.io/fa/)**، برای اطلاعات کامل درباره `THEHOLE_LEDGER`، بازیابی و محدودیت‌های qualification به [RELEASE.md](RELEASE.md) و برای استقرار کانتینری به [RUSTOPS.md](RUSTOPS.md) مراجعه کنید.

---

## امنیت و مشارکت

- **گزارش آسیب‌پذیری:** از طریق [GitHub Security Advisories](https://github.com/theholecore/thehole/security/advisories/new) ([SECURITY.md](SECURITY.md)).
- **مشارکت:** پیش از ارسال PR، فایل‌های [CONTRIBUTING.md](CONTRIBUTING.md) و [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md) را بخوانید.

---

## لایسنس و منبع

منتشرشده تحت لایسنس **GNU Affero General Public License v3.0** ([LICENSE](LICENSE)).

`thehole` یک فورک عمومی از [Zurvan](https://github.com/Zurvan-Core/Zurvan) برای پنل [Gozar](https://github.com/theholecore/gozar) است.

</div>
