# Changelog

## Unreleased

- **Breaking.** `WireConnection.isLossless`, true where a wire never loses, repeats, or reorders a payload (WebSocket, loopback). A custom connection must implement it. `Session.isLossless` passes it on.
- `ManualSimulatorClock` runs a `SimulatorConnection`'s delays on time the test advances, so a lossy-link test takes no real time and repeats exactly.
- A client refused for a schema mismatch can be told what differs. Give `schemaParts` to `connectSession` and `SessionListener`, and `SessionRejected.differences` names each part.

## 0.1.0

- Wire primitives: `ByteWriter`/`ByteReader` (little-endian, varints, f32, length-prefixed strings), 32-bit `fnv1a32` name hash.
- Transport abstraction: `Channel`/`NetMessage`/`WireConnection`, `LoopbackConnection`, WebSocket transport (native and web), and a latency/jitter/loss/duplication `SimulatorConnection`.
- Session layer: versioned handshake with schema-hash slot and peer-id assignment, per-connection `ByteBudget` accounting.
- `NetClock` server-tick sync and a fixed-timestep `TickLoop`.
