import 'dart:typed_data';

import 'package:dashwire/dashwire.dart';
import 'package:dashwire_replication/src/sync/input.dart';
import 'package:dashwire_replication/src/sync/messages.dart';
import 'package:test/test.dart';

Uint8List _bytes(List<int> b) => Uint8List.fromList(b);

void main() {
  group('input command wire format', () {
    test('encodeInputCommand golden bytes', () {
      final encoded = encodeInputCommand([
        (5, _bytes([0xaa])),
        (6, _bytes([0xbb, 0xcc])),
      ]);
      expect(encoded, [
        0x08, // MessageKind.inputCommand
        0x02, // count
        0x05, 0x01, 0xaa, // tick 5, len 1, payload
        0x06, 0x02, 0xbb, 0xcc, // tick 6, len 2, payload
      ]);
    });

    test('writeAck golden bytes', () {
      final buffer = ServerInputBuffer();
      final r = ByteReader(
        encodeInputCommand([
          (5, _bytes([1])),
          (6, _bytes([2])),
          (7, _bytes([3])),
          (8, _bytes([4])),
          (9, _bytes([5])),
          (10, _bytes([6])),
        ]),
      )..readU8();
      buffer.ingest(r);
      buffer.consume(7); // applied 7, leaves 8,9,10 buffered

      final w = ByteWriter(8);
      buffer.writeAck(w);
      expect(w.toBytes(), [
        0x09, // MessageKind.inputAck
        0x07, // lastAppliedTick
        0x03, // depth (8, 9, 10)
      ]);
    });
  });

  group('ServerInputBuffer', () {
    ServerInputBuffer ingest(
      ServerInputBuffer buffer,
      List<(int, Uint8List)> commands,
    ) {
      final r = ByteReader(encodeInputCommand(commands))..readU8();
      buffer.ingest(r);
      return buffer;
    }

    test('consume returns the exact tick and advances applied', () {
      final buffer = ingest(ServerInputBuffer(), [
        (5, _bytes([50])),
        (6, _bytes([60])),
      ]);
      expect(buffer.depth, 2);
      expect(buffer.consume(5), [50]);
      expect(buffer.lastAppliedTick, 5);
      expect(buffer.starvedLast, isFalse);
      expect(buffer.depth, 1); // 6 remains
      expect(buffer.consume(6), [60]);
      expect(buffer.depth, 0);
    });

    test('a missing tick holds the last input and flags starvation', () {
      final buffer = ingest(ServerInputBuffer(), [
        (5, _bytes([50])),
      ]);
      buffer.consume(5);
      expect(buffer.consume(6), [50]); // hold-last
      expect(buffer.starvedLast, isTrue);
      expect(buffer.lastAppliedTick, 5); // unchanged while holding
    });

    test('commands at or before the applied tick are ignored', () {
      final buffer = ingest(ServerInputBuffer(), [
        (5, _bytes([50])),
      ]);
      buffer.consume(5);
      ingest(buffer, [
        (4, _bytes([40])), // stale, dropped
        (7, _bytes([70])),
      ]);
      expect(buffer.depth, 1); // only 7
      expect(buffer.consume(7), [70]);
    });

    test('the window caps buffered future ticks, keeping the newest', () {
      final buffer = ingest(ServerInputBuffer(window: 3), [
        (1, _bytes([1])),
        (2, _bytes([2])),
        (3, _bytes([3])),
        (4, _bytes([4])),
        (5, _bytes([5])),
      ]);
      expect(buffer.depth, 3);
      expect(buffer.consume(1), isNull); // 1 and 2 were dropped
      expect(buffer.consume(3), [3]);
    });

    test('stops holding the last input after maxHoldTicks', () {
      final buffer = ingest(ServerInputBuffer(maxHoldTicks: 3), [
        (5, _bytes([50])),
      ]);
      expect(buffer.consume(5), [50]);
      expect(buffer.consume(6), [50]);
      expect(buffer.consume(8), [50]); // the last held tick
      expect(buffer.consume(9), isNull);
      expect(buffer.starvedLast, isTrue); // still waiting on the peer
      expect(buffer.consume(20), isNull);

      // A new command takes over, and is held in its turn.
      ingest(buffer, [
        (21, _bytes([21])),
      ]);
      expect(buffer.consume(21), [21]);
      expect(buffer.starvedLast, isFalse);
      expect(buffer.consume(24), [21]);
      expect(buffer.consume(25), isNull);
    });

    test('a hold of zero never re-uses an input', () {
      final buffer = ingest(ServerInputBuffer(maxHoldTicks: 0), [
        (5, _bytes([50])),
      ]);
      expect(buffer.consume(5), [50]);
      expect(buffer.consume(6), isNull);
    });

    test('inactive until the first command arrives', () {
      final buffer = ServerInputBuffer();
      expect(buffer.isActive, isFalse);
      expect(buffer.consume(1), isNull);
      expect(buffer.starvedLast, isFalse); // not starving, just idle
      ingest(buffer, [
        (2, _bytes([2])),
      ]);
      expect(buffer.isActive, isTrue);
    });
  });

  group('ClientInputSender', () {
    // Sends ticks 1 to [count] and returns how many commands each message
    // carried when it reached the server.
    Future<List<int>> commandsPerMessage(
      WireConnection Function(WireConnection) wrap,
      int count,
    ) async {
      final (clientEnd, serverEnd) = LoopbackConnection.pair();
      final accept = SessionListener(
        schemaHash: 1,
        tickRate: 30,
        currentTick: () => 0,
      ).accept(serverEnd);
      final client = await connectSession(wrap(clientEnd), schemaHash: 1);
      final server = (await accept)!;

      final counts = <int>[];
      final sub = server.appMessages.listen((message) {
        final r = ByteReader(message.payload);
        if (r.readU8() == MessageKind.inputCommand) counts.add(r.readVarUint());
      });
      final sender = ClientInputSender(client, redundancy: 4);
      for (var tick = 1; tick <= count; tick++) {
        sender.send(tick, _bytes([tick]));
      }
      await Future<void>.delayed(const Duration(milliseconds: 20));
      await sub.cancel();
      await client.close();
      return counts;
    }

    test('sends each command once over a lossless session', () async {
      expect(await commandsPerMessage((c) => c, 6), [1, 1, 1, 1, 1, 1]);
    });

    test('resends a tail of recent commands over a lossy one', () async {
      final counts = await commandsPerMessage(
        (c) => SimulatorConnection(
          c,
          // Jitter alone makes the wire count as lossy, and drops nothing.
          const SimulatedConditions(jitter: Duration(microseconds: 1)),
        ),
        6,
      );
      expect(counts..sort(), [1, 2, 3, 4, 4, 4]);
    });
  });
}
