# Changelog

## Unreleased

- **Breaking.** `WireConnection.isLossless`, true where a wire never loses, repeats, or reorders a payload (WebSocket, loopback). A custom connection must implement it. `Session.isLossless` passes it on.
- `ManualSimulatorClock` runs a `SimulatorConnection`'s delays on time the test advances, so a lossy-link test takes no real time and repeats exactly.
- A client refused for a schema mismatch can be told what differs. Give `schemaParts` to `connectSession` and `SessionListener`, and `SessionRejected.differences` names each part.
- A client whose connection drops can come back as the same peer. A session carries a `resumeToken`, and passing it to `connectSession` inside the listener's `resumeWindow` (30 s) returns the earlier peer id with `Session.resumed` set.
- Fix `SimulatorConnection` delivering reliable payloads out of order when they were sent a few microseconds apart.
- `Session.nowMicros()` reads the time source a session was opened with.

## 0.1.0

- Wire primitives: `ByteWriter`/`ByteReader` (little-endian, varints, f32, length-prefixed strings), 32-bit `fnv1a32` name hash.
- Transport abstraction: `Channel`/`NetMessage`/`WireConnection`, `LoopbackConnection`, WebSocket transport (native and web), and a latency/jitter/loss/duplication `SimulatorConnection`.
- Session layer: versioned handshake with schema-hash slot and peer-id assignment, per-connection `ByteBudget` accounting.
- `NetClock` server-tick sync and a fixed-timestep `TickLoop`.
