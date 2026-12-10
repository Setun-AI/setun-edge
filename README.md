# setun-edge

Erasure-coded UDP message passing for Setun frames. Track B of the plan in
`setun-planning/plans/2026-12-09_201807-distributed-frames-and-edge-network.md`.

A message is cut into chunks of 960 bytes, extended with RaptorQ repair
chunks, and sent one chunk per datagram (at most 1,200 bytes). Chunks are
grouped into Merkle trees of 32 and the origin signs each root with ed25519.
The receiver decodes from whichever chunks arrive first, so a lost datagram
costs no round trip.

Two ways to send:

- **Broadcast** (`Caster::broadcast`): each chunk goes to one first-hop peer,
  which forwards it to all the others. Every receiver gets chunks over as many
  paths as there are peers.
- **Unicast** (`Caster::unicast`): chunks go straight to one peer, which
  acknowledges. More chunks follow at each timeout until the ack arrives.

## Layout

| Path | What it holds |
|---|---|
| `src/wire.rs` | Datagram format, Merkle trees, signatures |
| `src/code.rs` | RaptorQ encoding and reassembly |
| `src/cast.rs` | Broadcast, unicast, verification, forwarding. No I/O |
| `src/links.rs` | Delay, loss and jitter model; city coordinates |
| `src/sim.rs` | Virtual-time network with faulty relays, for tests |
| `src/bin/edge-testnet.rs` | Six nodes over real UDP on loopback |
| `src/bin/setun-edged.rs` | The node daemon Setun talks to |
| `results/` | Output of testnet runs |

## The daemon

`setun-edged` is one node: it owns the UDP socket and gives a local program a
socket API to send to one peer, broadcast to the group, and receive.

```sh
setun-edged --dir DIR --udp HOST:PORT
```

- `DIR/.setun/node.key`: the node's ed25519 seed in hex (Setun's node key).
- `DIR/.setun/edge-peers.json`: every node of the group, this one included,
  as `{"peers":[{"name","pubkey","udp","weight"}]}`. All nodes hold the same
  list.
- The daemon writes `DIR/.setun/edge.api` (mode 0600): the loopback address of
  the API and a token a client must present.

Setun uses it for remote frames: `setun worker --edge`, and peers added with
`--addr edge`. The API frames are described at the top of
`src/bin/setun-edged.rs`.

`--delay-ms`, `--jitter-ms` and `--loss` hold or drop outgoing datagrams, to
model a long or lossy link on one machine. `--rto-ms` and `--deadline-ms` set
the unicast retry interval and when a unicast is given up.

## Run

```sh
cargo test                                   # 13 tests, a few seconds
cargo run --release --bin edge-testnet       # about two minutes
cargo run --release --bin edge-testnet -- --quick --seed 7
```

The testnet busy-polls on six threads, so it wants six idle cores.

## Not built yet

- Encryption (B6). Datagrams are signed but sent in the clear.
- Relay path selection (B7) and measurement on real links (B8).
- Rate limiting: a forged datagram costs the receiver one signature check.

## License

Apache-2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
