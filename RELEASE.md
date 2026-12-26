## Unreleased Split-IP

Local debug builds passed the two-node XHTTP checks in both upload modes. Independent options require matching Gozar, agents and cores. The archived release below predates these additions.

Stage both nodes with shared settings first. After enabling [independent settings](docs/transports-tls.md#split-xhttp-over-http2), verify policy confirmation, client imports, a transfer and one usage record on the upload owner. Restart the download core and reconnect. Before downgrading, revert to the shared port, path and identity, clear unsupported options, confirm both nodes and refresh client profiles. Keep the current usage ledger. Packaged upgrade and rollback tests remain open.

## Paired release v0.2.0

This build targets Linux x86_64 with glibc 2.39 or newer. Use the same version of [Gozar](https://github.com/theholecore/gozar/releases/tag/v0.2.0), its agent and [thehole](https://github.com/theholecore/thehole/releases/tag/v0.2.0). Download each archive and SHA256SUMS to a separate directory. Verify the archive before extraction. Checksums detect corruption and are unsigned.

```bash
sha256sum --strict -c SHA256SUMS
tar -xzf thehole-v0.2.0-linux-x86_64.tar.gz
bash thehole-v0.2.0-linux-x86_64/install.sh
```

The installer verifies the extracted files and switches the per-product `current` symlink under `$HOME/.local/opt` or `$PREFIX`. It never starts a service. Archive names use the fork brands. Installed binaries also have legacy aliases. Build from the tagged source on older systems.

## Managed operation

Use one controller writer and one private on-disk SQLite ledger per core. Set `THEHOLE_LEDGER` to an absolute, persistent, writable path on the controller and independently on each remote core. The local child inherits the controller's setting. The generated core API section carries `require_ledger = true`. Without enrollment, a legacy process still uses volatile counters. Never reuse a ledger across nodes or deploy legacy mode for quota enforcement.

Keep core management on a loopback IP with gRPC disabled. Use independent random secrets of at least 32 bytes. Keep files and environments private. On the controller set `DIDVAN_MASTER_KEY`, `DIDVAN_ZURVAN_TOKEN`, `DIDVAN_ZURVAN_BIN` (absolute thehole path), `DIDVAN_LISTEN=127.0.0.1:8443`, `DIDVAN_ZURVAN_API=http://127.0.0.1:9090` and persistent `DIDVAN_DATABASE_URL` and `DIDVAN_ZURVAN_CONFIG`. Bootstrap with `DIDVAN_INIT_USERNAME` and `DIDVAN_INIT_PASSWORD` in a private environment, then remove the bootstrap variables. Use HTTPS for clients, enable `DIDVAN_SECURE_COOKIES` over HTTPS and protect admin access. Only use plaintext test inbounds on loopback.

For a new edge start the core with a private bootstrap configuration containing a loopback REST listener, `api.require_ledger = true`, a unique `api.secret`, and a direct outbound. Keep the controller secret off the edge. Configure the agent with `DIDVAN_CONTROLLER_URL` (HTTPS), `DIDVAN_NODE_NAME`, `DIDVAN_API_KEY`, `DIDVAN_ZURVAN_CONFIG`, `DIDVAN_ZURVAN_API_URL` and the matching local `DIDVAN_ZURVAN_TOKEN`. Use a 15 second heartbeat and the default 60 second policy lifetime. Synchronize clocks. Expired policies deny traffic even when the agent has stopped.

## Accounting and recovery

A core reserves quota in SQLite before forwarding and confirms the accepted bytes after writing. A crash or interrupted write can leave `unsettled` bytes. Those reservations reduce capacity and stay separate from confirmed usage. Reconcile them against independent evidence before making adjustments. A snapshot identifies the ledger by `runtime_id` and each account by UUID and quota epoch. Repeating a snapshot does not duplicate confirmed usage.

The panel's encrypted configuration export omits the managed ledger, account assignments, operation history and revocations. Managed mode refuses to merge that export through the restore API. Back up the controller database, vault key, configurations and node ledgers together using a consistent SQLite backup or a clean shutdown. Migration 0011 assigns existing users to the local node and records the existing usage baseline. Keep the old binaries and a pre-migration backup. Rollback requires restoring a compatible data set, reconciling intervening usage and waiting for outstanding grants to expire. Replacing a pinned ledger stops renewal. Never delete ledger pins to reset counters.

## REALITY and node acknowledgements

Use the paired panel, agent and core. The Linux archive includes a required sibling executable named `thehole-reality` and third-party notices. Build it with Go 1.27 using `bash packaging/reality/build.sh` in the core checkout before packaging. The core passes accepted connections to the pinned XTLS REALITY implementation over a private Unix socket. The worker opens no additional listening port. Keep the installation directory writable only by trusted operators. Replacing a failed worker allows new connections. Clients on that worker must reconnect.

Configure a valid TLS destination, DNS server names, an X25519 private key and one or more even-length hex short IDs of up to 16 digits. Gozar derives the public key for subscriptions. Keep node clocks synchronized. Do not copy private keys into client profiles.

An agent now confirms the latest lease after the core accepts it and any changed configuration is persisted. An old agent cannot confirm these leases. The controller only advertises managed grants with an active confirmation and matching inbound settings. Confirmations are in memory. Subscriptions may be empty after a controller restart until renewal. If a node disconnects, a previous confirmation may remain visible until its expiration. A successful provisioning request alone does not establish edge availability.

## Policy history

Migration 0012 and the core ledger track policy succession per node. A controller offers a fresh lease based on the last applied identifier reported by the core. The core durably records the new identifier before installing grants. A lost response can be reconciled on the next snapshot. Replayed policies and divergent copies fail closed. Use a single controller writer and one agent per ledger. Upgrade all components together. Before first activation, back up each ledger and the database together. An older core cannot report the required policy identifier.

If the history diverges, isolate the node and restore a matched pair from a known good backup. Preserve all copies for reconciliation. Rolling back both stores together cannot detect a missing event by itself. Reconcile revocations and usage against independent records before resuming service.

## Recovery check

Run the paired test with `GOZAR_RECOVERY=1` on an isolated Linux system with IPv6 loopback. This exercises the IPv6 share link, IPv4 and IPv6 destinations, subscription token rotation, refusal to merge an old partial export, and a cold SQLite backup restored in a fresh directory. It verifies the last captured deletion, recorded usage, ledger identity and replay of the original order. The test also restores the controller to before deletion with a current ledger and verifies that no grants resume. Use GOZAR_ISOLATION=1 separately to test reseller ownership, capacity races, malformed credentials and concurrent updates during revocation.

## Qualification limits

Managed profiles are limited to VLESS. The isolated reference test covers VLESS over raw TCP with REALITY and Xray 26.12.22. It checks generated profiles, round trips, short ID rejection, worker recovery and revocation. Vision and other client implementations are unqualified. Local TLS/XHTTP checks do not qualify mobile clients, arbitrary transport combinations, production load, public networks or billing. Release qualification requires two continuous hours in each isolated path. This short run does not establish multi-day reliability. Per-user byte quotas are statically split across the assigned nodes. Unused portions stay on their original nodes. Changes reach an offline node only on successful synchronization or lease expiry. IP limits and inbound-wide totals are not strict global concurrency or traffic controls. Avoid selling those guarantees.

## Control plane

Use a single authenticated writer. The agent reads `GET /api/v1/stats/snapshot`, reports cumulative usage to Gozar, then posts the controller policy to `POST /api/v1/managed`. Policies carry `config_toml`, `ledger`, `until` and `grants`. The core validates the ledger and a maximum 120 second lifetime and ties each permission to the account, epoch, inbound and expiry. Do not mix direct legacy user changes with managed policy writes. Restarting a managed core requires a fresh policy.

Managed VLESS listeners must acquire their TCP sockets before the core confirms a configuration. A bind error rejects that revision. The controller cannot advertise a new grant on the failed port. Resolve the port conflict and allow the next synchronization to retry. An earlier confirmed lease can remain visible until it expires. A successful bind does not establish reachability from a client network.
