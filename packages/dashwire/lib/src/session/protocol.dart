/// Session frame layout. Every payload on a session connection starts with a
/// kind byte; the handshake runs on the reliable channel, pings on the
/// unreliable channel, and app frames pass through on whichever channel the
/// caller chose.
library;

import 'dart:typed_data';

import '../wire/byte_reader.dart';
import '../wire/byte_writer.dart';

/// Frame kind, the first byte of every session payload.
abstract final class FrameKind {
  /// Client hello, varint protocol version, u32 schema hash, auth token
  /// bytes, then the resume token bytes of an earlier session (empty for a
  /// first connection).
  static const int hello = 1;

  /// Server accept, varint peer id, tick rate, server tick, server micros,
  /// then this session's resume token bytes and a u8 that is 1 when the
  /// client got its earlier peer id back.
  static const int accept = 2;

  /// Server reject, u8 [RejectCode], reason string, then the server's schema
  /// parts when it has any to name what a mismatched client differs in, a
  /// varint group count, and per group its name, a varint member count, and
  /// each member's name and u32 hash.
  static const int reject = 3;

  /// varint client-send micros.
  static const int ping = 4;

  /// varint client-send micros echo, server micros, server tick.
  static const int pong = 5;

  /// App payload, raw bytes follow.
  static const int app = 6;
}

abstract final class RejectCode {
  static const int versionMismatch = 1;
  static const int schemaMismatch = 2;
  static const int authFailed = 3;
}

/// Session protocol version, bumped on any frame-layout change an older end
/// could not read. Fields added at the end of a frame do not count, since
/// an older reader stops before them.
const int protocolVersion = 1;

/// Encodes a [FrameKind.hello] frame.
Uint8List encodeHello({
  required int schemaHash,
  required List<int> authToken,
  required List<int> resumeToken,
}) =>
    (ByteWriter(48)
          ..writeU8(FrameKind.hello)
          ..writeVarUint(protocolVersion)
          ..writeU32(schemaHash)
          ..writeLengthPrefixedBytes(authToken)
          ..writeLengthPrefixedBytes(resumeToken))
        .toBytes();

/// Encodes a [FrameKind.accept] frame.
Uint8List encodeAccept({
  required int peerId,
  required int tickRate,
  required int serverTick,
  required int serverMicros,
  required List<int> resumeToken,
  required bool resumed,
}) =>
    (ByteWriter(48)
          ..writeU8(FrameKind.accept)
          ..writeVarUint(peerId)
          ..writeVarUint(tickRate)
          ..writeVarUint(serverTick)
          ..writeVarUint(serverMicros)
          ..writeLengthPrefixedBytes(resumeToken)
          ..writeU8(resumed ? 1 : 0))
        .toBytes();

/// A schema broken into named groups of named hashes, a replica type and its
/// fields say, so two ends whose schemas differ can say where.
typedef SchemaParts = Map<String, Map<String, int>>;

/// Encodes a [FrameKind.reject] frame. Groups and members go in name order,
/// so equal parts always encode to the same bytes.
Uint8List encodeReject(int code, String reason, SchemaParts parts) {
  final w = ByteWriter(64)
    ..writeU8(FrameKind.reject)
    ..writeU8(code)
    ..writeString(reason);
  if (parts.isEmpty) return w.toBytes();
  w.writeVarUint(parts.length);
  for (final group in parts.keys.toList()..sort()) {
    final members = parts[group]!;
    w
      ..writeString(group)
      ..writeVarUint(members.length);
    for (final member in members.keys.toList()..sort()) {
      w
        ..writeString(member)
        ..writeU32(members[member]!);
    }
  }
  return w.toBytes();
}

/// Reads the parts that may follow a reject frame's reason. Empty when the
/// server sent none.
SchemaParts readRejectParts(ByteReader r) {
  final parts = <String, Map<String, int>>{};
  if (r.remaining == 0) return parts;
  final groups = r.readVarUint();
  for (var g = 0; g < groups; g++) {
    final name = r.readString();
    final members = <String, int>{};
    final count = r.readVarUint();
    for (var m = 0; m < count; m++) {
      final member = r.readString();
      members[member] = r.readU32();
    }
    parts[name] = members;
  }
  return parts;
}

/// Where [local] and [remote] disagree, one phrase each, in name order. A
/// group missing from one end is named once, without its members.
List<String> describeSchemaDifferences(SchemaParts local, SchemaParts remote) {
  final out = <String>[];
  final groups = {...local.keys, ...remote.keys}.toList()..sort();
  for (final group in groups) {
    final mine = local[group];
    final theirs = remote[group];
    if (mine == null) {
      out.add("'$group' is only on the server");
      continue;
    }
    if (theirs == null) {
      out.add("'$group' is only on this client");
      continue;
    }
    final members = {...mine.keys, ...theirs.keys}.toList()..sort();
    for (final member in members) {
      final a = mine[member];
      final b = theirs[member];
      if (a == b) continue;
      if (a == null) {
        out.add("'$group.$member' is only on the server");
      } else if (b == null) {
        out.add("'$group.$member' is only on this client");
      } else {
        out.add("'$group.$member' differs");
      }
    }
  }
  return out;
}
