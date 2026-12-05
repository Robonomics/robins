# edge pubsub

`edge pubsub relay` is an experimental Unix gossipsub relay. It uses Rust libp2p
0.57.1 and does not provide IPFS storage, DHT, or the Kubo HTTP API. Messages
are forwarded as bytes without application-level signature verification or
durable storage.

**Not ready for production replacement:** browser/WSS compatibility, the
200-browser memory target, Kubo baseline, and installed-systemd operation have
not yet been verified. WebTransport is not implemented: rust-libp2p 0.57.1
provides a browser-side WebTransport transport but not a native server. The
current per-IP limit applies to inbound transport IPs, not outbound connections.

## Running

Create a protected state directory owned by the daemon user. The default
identity is `/var/lib/edge-pubsub/key`; `relay` generates an Ed25519 key if absent.
The key uses libp2p's protobuf private-key encoding and mode `0600`. Existing
keys with other permissions, symlinks, and non-Ed25519 keys are rejected.
Back up the key securely: replacing it changes the Peer ID and requires
updating every bootstrap address. `id` requires an existing key. `keygen`
refuses replacement unless `--force` is specified.

```sh
edge pubsub keygen --out /var/lib/edge-pubsub/key
edge pubsub id --identity /var/lib/edge-pubsub/key
edge pubsub relay \
  --listen /ip4/0.0.0.0/tcp/4001 \
  --listen /ip4/127.0.0.1/tcp/4002/ws \
  --topic airalab.lighthouse.5.robonomics.eth \
  --topic sensors.social/v1 \
  --topic sensors.social/v1/staging \
  --identity /var/lib/edge-pubsub/key \
  --bootstrap /dns4/peer.example/tcp/4001/p2p/PEER_ID
```

Replace `PEER_ID` with the actual peer ID. Repeat `--listen`, `--topic`, and
`--bootstrap` as needed; all relays must subscribe to the same intended topics
and bootstrap to one another. Bootstrap addresses must end in `/p2p/PEER_ID`.
The node retries disconnected bootstrap peers every 15 seconds. TCP and WS
use Noise and Yamux. Only loopback WS listeners are accepted; the server does
not load TLS certificates. Remote subscription topics are restricted to the
configured topics; duplicate or empty topics are rejected. Message IDs use the
universal topic-aware scheme described in [Message IDs](#message-ids).

`--max-connections`, `--max-inbound`, `--max-inbound-per-ip`,
`--max-inbound-per-loopback-ip`, and
`--max-memory` limit connections. The memory setting is an RSS threshold for
admitting new connections, not a hard memory cap. The default 256 KiB
gossipsub frame limit has not been validated against production CPS payloads.
When nginx proxies WS, the per-IP limit sees nginx's loopback address, not the
browser's IP. The default per-IP limits are 20 for non-loopback and 400 for
loopback, both subject to the overall inbound limit of 400. Enforce browser-IP
limits in nginx or at the network edge; local processes can also consume the
loopback allowance. The
gossipsub IP-colocation scoring penalty exempts loopback for the same reason.
Forwarded headers are never used for admission decisions. If another proxy is
placed in front of nginx, configure nginx's real-IP module to trust only that
proxy's explicit addresses before applying browser-IP limits.

`watch`, `publish`, and `peers` require a remote `--peer` and a single `--topic`;
they do not start a relay or discover a default peer. They time out after 10
seconds by default. `watch --json` outputs JSON Lines with base64 payloads.
Non-JSON watch output is byte-exact: it writes each raw payload unchanged and
appends nothing. Pass `--newline` to add one explicit `\n` after each payload
when line framing is wanted (it cannot be combined with `--json`). `publish` reads
stdin or `--file`; a successful publish means the message was queued, not
that recipients acknowledged delivery. `peers` reports directly connected
subscribers after a one-second discovery period following connection, not the
remote relay's other peers. A connected peer with no observed subscription
produces no output. `peers --json` emits one JSON object per line with a
`peer` field. Run `edge pubsub COMMAND --help`
for options and examples.

## WSS and browser configuration

nginx must terminate TLS and proxy WebSocket upgrades to the loopback listener.
For example, within an existing HTTPS server block:

```nginx
location / {
    proxy_pass http://127.0.0.1:4002;
    proxy_http_version 1.1;
    proxy_set_header Upgrade $http_upgrade;
    proxy_set_header Connection "upgrade";
    proxy_read_timeout 3600s;
}
```

Manage WSS certificates and renewal in nginx, not edge. Open the public TCP
port only when server peers need it; do not expose port 4002. Configure DNS AAAA
records only when the corresponding IPv6 listener and firewall work.

The current `PinoutLimited/sensors.social` frontend uses js-libp2p 0.46.11
and `@chainsafe/libp2p-gossipsub` 10.1.1. Its
`src/config/default/config.json` field `LIBP2P.bootstrappers` is an array of
multiaddrs; `src/utils/libp2p.js` enables WebSockets, Noise, Yamux, WebRTC and
circuit relay, but not WebTransport. A new WSS address has the form
`/dns4/HOST/tcp/443/wss/p2p/PEER_ID`. Update the frontend configuration and
redeploy it when the host or Peer ID changes. No frontend configuration has
been changed in this repository.

**Message-ID migration:** the frontend does not configure `msgIdFn`, so
js-libp2p gossipsub 10.1.1 (StrictSign) derives IDs from the publisher Peer ID
and sequence number. The connectivity-cloud broadcaster
(gossipsub 14.1.2, protobuf public key plus sequence number) likewise uses the
default. Both must set `msgIdFn` to the [scheme below](#message-ids) before
gossip interoperability is relied upon. The broadcaster's code defaults to
topic `sensors.social/v1` (despite a different default stated in its README),
which is included in the example systemd unit.

For rollout, first add a fourth node alongside all existing entries; confirm
traffic and browser compatibility before retiring old nodes one at a time.
Do not treat the current Rust-only integration tests as browser validation.

## Message IDs

Every GossipSub participant (edge gateway, relay, browser, connectivity-cloud
broadcaster) and every topic, including map topics, uses one Message ID:

```text
SHA-256(domain || topic_length || topic || payload)
```

- `domain`: the UTF-8 bytes of `sensors.social/msgid/v1` followed by one zero
  byte.
- `topic_length`: the UTF-8 byte length of the topic as an unsigned 32-bit
  big-endian integer.
- `topic`: the exact GossipSub topic name as UTF-8.
- `payload`: the original raw message bytes, never decoded, normalized or
  re-serialized.

The same payload on different topics therefore has different IDs, and
byte-identical payloads on one topic are deduplicated, including when a message
reaches a node both through the connectivity-cloud path and a fallback edge
relay. This is a protocol-wide breaking change with no legacy compatibility:
the former payload-only SHA-256 ID is removed, and a participant using a
different scheme will not deduplicate against upgraded peers.

Shared test vectors are in
[`tests/fixtures/msgid-vectors.json`](tests/fixtures/msgid-vectors.json)
(`topic`, `payload_hex`, `message_id_hex`). They are verified by the Rust
unit test `message_ids_match_shared_vectors` and are intended to move to
connectivity-protocol so Rust and JavaScript implementations are checked against
the same file.

### Migration checklist

The migration is complete only when all of the following hold:

1. robins (this repository), sensors.social, connectivity-cloud and
   connectivity-protocol all implement the scheme above and pass the shared
   vectors.
2. Browser JavaScript GossipSub interoperates with a Rust edge relay over WSS.
3. The connectivity-cloud PubSub broadcaster interoperates with a Rust edge
   relay.
4. The same topic and byte-identical payload yield identical IDs in every
   implementation.
5. A message arriving through both the primary connectivity-cloud path and the
   fallback edge relay path is delivered once.

The tests in this repository cover Rust-to-Rust behaviour only (including
suppression of identical payloads from distinct publishers); items 2 to 5 need
integration tests in the other repositories.

## Metrics and packaging

`--metrics` defaults to `127.0.0.1:9102`; `GET /metrics` exposes
`edge_pubsub_process_resident_memory_bytes`, `edge_pubsub_connections` by transport,
and bounded-topic `edge_pubsub_gossipsub_*` metrics from libp2p. Only configured
topics are tracked. The libp2p metrics include message counts and bytes,
subscribed peers, and invalid messages. `edge_pubsub_rejected_connections_total`
counts inbound connection setup failures, including admission rejections.
The libp2p invalid-message metrics do not cover every rejected frame.

`cargo install --path crates/edge` installs only the binary, not a systemd
unit. The Debian package metadata includes the Linux `edge-pubsub.service`; build an OS
package with `cargo deb -p edge` and install the resulting `.deb`. The unit
uses a systemd dynamic unprivileged user and a writable `StateDirectory`.
The 192 MiB systemd limit and 4096 file descriptor limit are provisional,
not validated for 200 browsers; measure RSS and connection counts on the target
workload and override them in a drop-in before production deployment.
The relay shuts down gracefully on SIGINT or SIGTERM, so `systemctl stop`
(which sends SIGTERM) exits with status 0.
Nightly and release Debian artifacts reuse the static production binary built
by the Linux job (`cargo deb --profile production --no-build`).
Before enabling it, use a systemd drop-in to replace `ExecStart` with the
deployment's full topic and bootstrap lists. Then run
`systemctl daemon-reload` and `systemctl enable --now edge-pubsub.service`. Logs are
collected from stdout/stderr by journald.

The Nix overlay also exposes `edge` (`nix run .#edge -- pubsub --help`).
On Linux its output includes the systemd unit with the executable path adjusted
to the Nix store; installing the package does not itself enable the service.
