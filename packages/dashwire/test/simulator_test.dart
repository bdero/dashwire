import 'dart:async';
import 'dart:typed_data';

import 'package:dashwire/dashwire.dart';
import 'package:test/test.dart';

Uint8List _byte(int v) => Uint8List.fromList([v]);

void main() {
  test('delays delivery by roughly the configured latency', () async {
    final (a, b) = LoopbackConnection.pair();
    final sim = SimulatorConnection(
      a,
      const SimulatedConditions(latency: Duration(milliseconds: 50)),
    );
    final watch = Stopwatch()..start();
    final first = b.messages.first;
    sim.send(Channel.reliable, _byte(1));
    await first;
    expect(watch.elapsedMilliseconds, greaterThanOrEqualTo(45));
  });

  test('reliable ordering survives jitter', () async {
    final (a, b) = LoopbackConnection.pair();
    final sim = SimulatorConnection(
      a,
      const SimulatedConditions(
        latency: Duration(milliseconds: 5),
        jitter: Duration(milliseconds: 20),
        seed: 7,
      ),
    );
    final received = <int>[];
    final sub = b.messages.listen((m) => received.add(m.payload.single));
    for (var i = 0; i < 30; i++) {
      sim.send(Channel.reliable, _byte(i));
    }
    await Future<void>.delayed(const Duration(milliseconds: 120));
    expect(received, List.generate(30, (i) => i));
    await sub.cancel();
  });

  test('reliable order holds when sends are spread over time', () async {
    // Timers round to the millisecond, so sends a little apart used to be
    // delivered out of order once jitter clamped them to the same time.
    final (a, b) = LoopbackConnection.pair();
    final sim = SimulatorConnection(
      a,
      const SimulatedConditions(
        latency: Duration(milliseconds: 5),
        jitter: Duration(milliseconds: 20),
        seed: 3,
      ),
    );
    final received = <int>[];
    final sub = b.messages.listen(
      (m) => received.add(m.payload[0] | m.payload[1] << 8),
    );
    final spread = Stopwatch()..start();
    for (var i = 0; i < 400; i++) {
      sim.send(Channel.reliable, Uint8List.fromList([i & 0xff, i >> 8]));
      // Let a few microseconds pass between sends.
      final until = spread.elapsedMicroseconds + 20;
      while (spread.elapsedMicroseconds < until) {}
    }
    await Future<void>.delayed(const Duration(milliseconds: 120));
    expect(received, List.generate(400, (i) => i));
    await sub.cancel();
  });

  test('unreliable loss is applied at the configured rate', () async {
    final (a, b) = LoopbackConnection.pair();
    final sim = SimulatorConnection(
      a,
      const SimulatedConditions(unreliableLoss: 0.3, seed: 42),
    );
    var received = 0;
    final sub = b.messages.listen((_) => received++);
    const sent = 500;
    for (var i = 0; i < sent; i++) {
      sim.send(Channel.unreliable, _byte(i % 256));
    }
    await Future<void>.delayed(const Duration(milliseconds: 50));
    expect(received, greaterThan(sent * 0.6));
    expect(received, lessThan(sent * 0.8));
    await sub.cancel();
  });

  test('duplicates arrive when configured', () async {
    final (a, b) = LoopbackConnection.pair();
    final sim = SimulatorConnection(
      a,
      const SimulatedConditions(unreliableDuplicate: 0.5, seed: 3),
    );
    var received = 0;
    final sub = b.messages.listen((_) => received++);
    for (var i = 0; i < 200; i++) {
      sim.send(Channel.unreliable, _byte(1));
    }
    await Future<void>.delayed(const Duration(milliseconds: 50));
    expect(received, greaterThan(220));
    await sub.cancel();
  });

  test('inbound deliveries are also delayed and closed cleanly', () async {
    final (a, b) = LoopbackConnection.pair();
    final sim = SimulatorConnection(
      a,
      const SimulatedConditions(latency: Duration(milliseconds: 20)),
    );
    final got = sim.messages.first;
    b.send(Channel.reliable, _byte(9));
    expect((await got).payload, [9]);
    await sim.close();
    expect(sim.isOpen, isFalse);
    await sim.done;
  });

  test('is lossless only when nothing can drop, repeat, or reorder', () {
    SimulatorConnection over(SimulatedConditions conditions) =>
        SimulatorConnection(LoopbackConnection.pair().$1, conditions);

    expect(over(const SimulatedConditions()).isLossless, isTrue);
    expect(
      over(
        const SimulatedConditions(latency: Duration(milliseconds: 80)),
      ).isLossless,
      isTrue,
    );
    expect(
      over(const SimulatedConditions(unreliableLoss: 0.01)).isLossless,
      isFalse,
    );
    expect(
      over(const SimulatedConditions(unreliableDuplicate: 0.01)).isLossless,
      isFalse,
    );
    expect(
      over(
        const SimulatedConditions(jitter: Duration(milliseconds: 1)),
      ).isLossless,
      isFalse,
    );
  });

  group('manual clock', () {
    test('delivers exactly when time reaches the latency', () async {
      final clock = ManualSimulatorClock();
      final (a, b) = LoopbackConnection.pair();
      final sim = SimulatorConnection(
        a,
        const SimulatedConditions(latency: Duration(milliseconds: 50)),
        clock: clock,
      );
      final received = <int>[];
      final sub = b.messages.listen((m) => received.add(m.payload.single));

      sim.send(Channel.reliable, _byte(1));
      await Future<void>.delayed(const Duration(milliseconds: 20));
      expect(received, isEmpty, reason: 'real time does not move it');

      clock.advance(const Duration(microseconds: 49999));
      await Future<void>.delayed(Duration.zero);
      expect(received, isEmpty);

      clock.advance(const Duration(microseconds: 1));
      await Future<void>.delayed(Duration.zero);
      expect(received, [1]);
      expect(clock.nowMicros(), 50000);
      await sub.cancel();
    });

    test('keeps send order among deliveries due at the same time', () async {
      final clock = ManualSimulatorClock();
      final (a, b) = LoopbackConnection.pair();
      final sim = SimulatorConnection(
        a,
        const SimulatedConditions(latency: Duration(milliseconds: 10)),
        clock: clock,
      );
      final received = <int>[];
      final sub = b.messages.listen((m) => received.add(m.payload.single));
      for (var i = 0; i < 50; i++) {
        sim.send(Channel.unreliable, _byte(i));
      }
      clock.advance(const Duration(milliseconds: 10));
      await Future<void>.delayed(Duration.zero);
      expect(received, List.generate(50, (i) => i));
      await sub.cancel();
    });

    test('a lossy run repeats exactly from its seed', () async {
      Future<List<int>> run() async {
        final clock = ManualSimulatorClock();
        final (a, b) = LoopbackConnection.pair();
        final sim = SimulatorConnection(
          a,
          const SimulatedConditions(
            latency: Duration(milliseconds: 40),
            jitter: Duration(milliseconds: 25),
            unreliableLoss: 0.2,
            unreliableDuplicate: 0.1,
            seed: 99,
          ),
          clock: clock,
        );
        final received = <int>[];
        final sub = b.messages.listen((m) => received.add(m.payload.single));
        for (var i = 0; i < 200; i++) {
          sim.send(Channel.unreliable, _byte(i));
          clock.advance(const Duration(milliseconds: 1));
        }
        clock.advance(const Duration(seconds: 1));
        await Future<void>.delayed(Duration.zero);
        await sub.cancel();
        return received;
      }

      final first = await run();
      expect(first, isNot(List.generate(200, (i) => i)));
      expect(first.length, inInclusiveRange(150, 200));
      expect(await run(), first);
    });

    test('elapse times a reply from the step that delivered it', () async {
      final clock = ManualSimulatorClock();
      final (a, b) = LoopbackConnection.pair();
      final sim = SimulatorConnection(
        a,
        const SimulatedConditions(latency: Duration(milliseconds: 30)),
        clock: clock,
      );
      // The far end answers each payload at once.
      final echo = b.messages.listen((m) => b.send(m.channel, m.payload));
      int? answeredAt;
      final sub = sim.messages.listen((_) => answeredAt = clock.nowMicros());

      sim.send(Channel.reliable, _byte(7));
      await clock.elapse(const Duration(milliseconds: 100));
      // Out at 30 ms, answered within that step, back 30 ms later.
      expect(answeredAt, inInclusiveRange(60000, 61000));
      await echo.cancel();
      await sub.cancel();
    });

    test('a session handshake and clock sync run on it', () async {
      final clock = ManualSimulatorClock();
      final (clientEnd, serverEnd) = LoopbackConnection.pair();
      final accept = SessionListener(
        schemaHash: 1,
        tickRate: 60,
        currentTick: () => clock.nowMicros() * 60 ~/ 1000000,
        now: clock.nowMicros,
      ).accept(serverEnd);
      final sim = SimulatorConnection(
        clientEnd,
        const SimulatedConditions(latency: Duration(milliseconds: 50)),
        clock: clock,
      );
      final connecting = connectSession(
        sim,
        schemaHash: 1,
        now: clock.nowMicros,
        pingInterval: const Duration(milliseconds: 1),
      );
      // Real time only paces the ping timer; every delay is the clock's.
      Session? client;
      unawaited(connecting.then((s) => client = s));
      for (var i = 0; i < 40 && !(client?.clock.isSynchronized ?? false); i++) {
        await clock.elapse(const Duration(milliseconds: 50));
        await Future<void>.delayed(const Duration(milliseconds: 2));
      }
      await accept;
      expect(client, isNotNull);
      expect(client!.isLossless, isTrue);
      // A 50 ms link each way reads as a 100 ms round trip, exactly.
      expect(client!.clock.rttMillis, closeTo(100, 1.5));
      await client!.close();
    });
  });
}
