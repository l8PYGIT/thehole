# thehole on RustOps

Follow the [Gozar pair guide](https://github.com/theholecore/gozar/blob/codex/worker-ingress/RUSTOPS.md). Publish this Linux amd64 image first from `codex/worker-ingress` using the **RustOps image** workflow. It includes the CLI, the REALITY worker and dependency notices. Private GHCR packages must grant Gozar Actions read access.

Import thehole into the isolated `vpnforgods` stack with alias `thehole`, order 10, no domain and no project port. Set the shared `DIDVAN_ZURVAN_TOKEN` using `openssl rand -hex 32`. Use the successful workflow trigger and run a dry-run before deployment. Gozar follows at order 20.

The stack launcher writes a private temporary configuration, starts the managed core and keeps accounting in the named core_data volume at /data/core.ledger. Only the stack explicitly enables THEHOLE_STACK_API=1. The default managed runtime still requires loopback. Keep the management endpoint private. Only the trusted panel should share its bridge. RustOps probes http://127.0.0.1:19090/health on the host. Never forward port 19090 or container port 9090 to the Internet.

## VPN traffic

The host mapping 127.0.0.1:18443 forwards TCP to container port 18443. This is a separate data endpoint. Create the intended managed inbound in Gozar on 0.0.0.0:18443, configure the advertised external host and port, then route the chosen public TCP listener through a host TCP proxy to 127.0.0.1:18443. Use TLS passthrough for protocols terminating TLS at the core. Avoid conflicts with the HTTPS panel. No public listener, certificate or DNS record is created here. Additional inbound ports need their own loopback mappings and proxy routes. UDP is not mapped.

For optional Worker ingress follow the [Worker guide](https://github.com/theholecore/gozar/blob/codex/worker-ingress/worker/README.md) and set a separate 64-digit hex THEHOLE_WORKER_TOKEN on this project. The default stack leaves it disabled.

Keep exactly one writer. Stop the panel before the core for maintenance and start the core first. Back up and restore the core ledger together with the corresponding Gozar SQLite database and secrets. Never replace a live ledger with an empty volume.
