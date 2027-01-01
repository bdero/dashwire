import 'dart:async';
import 'dart:typed_data';

import 'package:dashwire/dashwire.dart';
import 'package:dashwire/src/session/protocol.dart';
import 'package:test/test.dart';

SessionListener _listener({
  int schemaHash = 0xabc,
  Future<bool> Function(Uint8List)? verify,
  int Function()? currentTick,
}) => SessionListener(
  schemaHash: schemaHash,
  tickRate: 30,
  currentTick: currentTick ?? () => 0,
  verifyToken: verify,
);

void main() {
  test('handshake assigns peer ids and carries app traffic', () async {
    final (clientEnd, serverEnd) = LoopbackConnection.pair();
    final serverSessionFuture = _listener().accept(serverEnd);
    final client = await connectSession(clientEnd, schemaHash: 0xabc);
    final server = (await serverSessionFuture)!;

    expect(client.peerId, 2);
    expect(server.peerId, 2);
    expect(client.tickRate, 30);
    expect(client.isClient, isTrue);
    expect(server.isClient, isFalse);

    final atServer = server.appMessages.first;
    client.sendApp(Channel.reliable, Uint8List.fromList([1, 2, 3]));
    expect((await atServer).payload, [1, 2, 3]);

    final atClient = client.appMessages.first;
    server.sendApp(Channel.unreliable, Uint8List.fromList([4]));
    final received = await atClient;
    expect(received.payload, [4]);
    expect(received.channel, Channel.unreliable);
    await client.close();
  });

  test('peer ids increment per connection', () async {
    final listener = _listener();
    final (c1, s1) = LoopbackConnection.pair();
    final (c2, s2) = LoopbackConnection.pair();
    final f1 = listener.accept(s1);
    final f2 = listener.accept(s2);
    final a = await connectSession(c1, schemaHash: 0xabc);
    final b = await connectSession(c2, schemaHash: 0xabc);
    await f1;
    await f2;
    expect({a.peerId, b.peerId}, {2, 3});
  });

  test('schema mismatch rejects with SessionRejected', () async {
    final (clientEnd, serverEnd) = LoopbackConnection.pair();
    final accept = _listener(schemaHash: 1).accept(serverEnd);
    await expectLater(
      connectSession(clientEnd, schemaHash: 2),
      throwsA(
        isA<SessionRejected>().having(
          (e) => e.code,
          'code',
          RejectCode.schemaMismatch,
        ),
      ),
    );
    expect(await accept, isNull);
  });

  test('encodeReject golden bytes', () {
    expect(encodeReject(RejectCode.authFailed, 'no', const {}), [
      0x03, // FrameKind.reject
      0x03, // RejectCode.authFailed
      0x02, 0x6e, 0x6f, // 'no'
    ]);
    expect(
      encodeReject(RejectCode.schemaMismatch, 'x', const {
        'b': {},
        'a': {'z': 0x04030201, 'y': 7},
      }),
      [
        0x03, // FrameKind.reject
        0x02, // RejectCode.schemaMismatch
        0x01, 0x78, // 'x'
        0x02, // two groups, in name order
        0x01, 0x61, 0x02, // 'a', two members
        0x01, 0x79, 0x07, 0x00, 0x00, 0x00, // 'y' = 7
        0x01, 0x7a, 0x01, 0x02, 0x03, 0x04, // 'z' = 0x04030201
        0x01, 0x62, 0x00, // 'b', no members
      ],
    );
  });

  test('reject parts survive a round trip', () {
    const parts = {
      'player': {'health': 1, 'rpc.fire': 0xffffffff},
      'dot': <String, int>{},
    };
    final r = ByteReader(encodeReject(2, 'why', parts));
    expect(r.readU8(), FrameKind.reject);
    expect(r.readU8(), 2);
    expect(r.readString(), 'why');
    expect(readRejectParts(r), parts);
    expect(r.remaining, 0);
  });

  test('describeSchemaDifferences names each kind of difference', () {
    expect(
      describeSchemaDifferences(
        const {
          'player': {'health': 1, 'aim': 2, 'mine': 3},
          'pet': {'name': 1},
          'same': {'a': 1},
        },
        const {
          'player': {'health': 9, 'aim': 2, 'theirs': 4},
          'bullet': {'speed': 1},
          'same': {'a': 1},
        },
      ),
      [
        "'bullet' is only on the server",
        "'pet' is only on this client",
        "'player.health' differs",
        "'player.mine' is only on this client",
        "'player.theirs' is only on the server",
      ],
    );
  });

  test('a schema mismatch names what differs when both ends say', () async {
    final (clientEnd, serverEnd) = LoopbackConnection.pair();
    final accept = SessionListener(
      schemaHash: 1,
      schemaParts: const {
        'player': {'health': 10},
      },
      tickRate: 30,
      currentTick: () => 0,
    ).accept(serverEnd);
    await expectLater(
      connectSession(
        clientEnd,
        schemaHash: 2,
        schemaParts: const {
          'player': {'health': 11},
        },
      ),
      throwsA(
        isA<SessionRejected>()
            .having((e) => e.differences, 'differences', [
              "'player.health' differs",
            ])
            .having(
              (e) => e.reason,
              'reason',
              "schema hash mismatch, 'player.health' differs",
            ),
      ),
    );
    expect(await accept, isNull);
  });

  test(
    'a schema mismatch stays plain when the client gives no parts',
    () async {
      final (clientEnd, serverEnd) = LoopbackConnection.pair();
      final accept = SessionListener(
        schemaHash: 1,
        schemaParts: const {
          'player': {'health': 10},
        },
        tickRate: 30,
        currentTick: () => 0,
      ).accept(serverEnd);
      await expectLater(
        connectSession(clientEnd, schemaHash: 2),
        throwsA(
          isA<SessionRejected>()
              .having((e) => e.differences, 'differences', isEmpty)
              .having((e) => e.reason, 'reason', 'schema hash mismatch'),
        ),
      );
      expect(await accept, isNull);
    },
  );

  test('failed auth rejects', () async {
    final (clientEnd, serverEnd) = LoopbackConnection.pair();
    final accept = _listener(verify: (t) async => false).accept(serverEnd);
    await expectLater(
      connectSession(
        clientEnd,
        schemaHash: 0xabc,
        authToken: Uint8List.fromList([1]),
      ),
      throwsA(
        isA<SessionRejected>().having(
          (e) => e.code,
          'code',
          RejectCode.authFailed,
        ),
      ),
    );
    expect(await accept, isNull);
  });

  test('token is delivered to the verifier', () async {
    final (clientEnd, serverEnd) = LoopbackConnection.pair();
    Uint8List? seen;
    final accept = _listener(
      verify: (t) async {
        seen = t;
        return true;
      },
    ).accept(serverEnd);
    await connectSession(
      clientEnd,
      schemaHash: 0xabc,
      authToken: Uint8List.fromList([9, 8, 7]),
    );
    await accept;
    expect(seen, [9, 8, 7]);
  });

  test('closing one side completes both sessions', () async {
    final (clientEnd, serverEnd) = LoopbackConnection.pair();
    final accept = _listener().accept(serverEnd);
    final client = await connectSession(clientEnd, schemaHash: 0xabc);
    final server = (await accept)!;
    await server.close();
    await client.done;
    expect(client.isOpen, isFalse);
  });

  test('clock converges through latency, jitter, and loss', () async {
    final (clientEnd, serverEnd) = LoopbackConnection.pair();
    var tick = 0;
    final accept = _listener(currentTick: () => tick).accept(serverEnd);
    final sim = SimulatorConnection(
      clientEnd,
      const SimulatedConditions(
        latency: Duration(milliseconds: 40),
        jitter: Duration(milliseconds: 15),
        unreliableLoss: 0.05,
        seed: 11,
      ),
    );
    final client = await connectSession(
      sim,
      schemaHash: 0xabc,
      pingInterval: const Duration(milliseconds: 25),
    );
    await accept;

    // Advance the server tick on a real timeline so tick estimates move.
    final ticker = Stopwatch()..start();
    while (ticker.elapsedMilliseconds < 700) {
      await Future<void>.delayed(const Duration(milliseconds: 10));
      tick = ticker.elapsedMilliseconds * 30 ~/ 1000;
    }

    final clock = client.clock;
    expect(clock.isSynchronized, isTrue);
    // True one-way latency is 40-55ms, so RTT should hover near 80-110.
    expect(clock.rttMillis, greaterThan(60));
    expect(clock.rttMillis, lessThan(140));
    // Server and client share a process, so true offset is near zero.
    final skewMillis =
        (clock.serverMicrosAt(defaultNowMicros()) - defaultNowMicros()).abs() /
        1000;
    expect(skewMillis, lessThan(30));
    // The input tick leads the estimated server tick.
    final nowTicks = clock.serverTicksAt(defaultNowMicros());
    expect(clock.inputTickAt(defaultNowMicros()), greaterThan(nowTicks));
    await client.close();
  });

  group('resume', () {
    test('hello and accept golden bytes', () {
      expect(
        encodeHello(
          schemaHash: 0x04030201,
          authToken: [0xaa],
          resumeToken: [0xbb, 0xcc],
        ),
        [
          0x01, // FrameKind.hello
          0x01, // protocol version
          0x01, 0x02, 0x03, 0x04, // schema hash
          0x01, 0xaa, // auth token
          0x02, 0xbb, 0xcc, // resume token
        ],
      );
      expect(
        encodeAccept(
          peerId: 2,
          tickRate: 30,
          serverTick: 300,
          serverMicros: 5,
          resumeToken: [0xdd],
          resumed: true,
        ),
        [
          0x02, // FrameKind.accept
          0x02, // peer id
          0x1e, // tick rate
          0xac, 0x02, // server tick 300
          0x05, // server micros
          0x01, 0xdd, // resume token
          0x01, // resumed
        ],
      );
    });

    test('a first session gets a token and is not resumed', () async {
      final (clientEnd, serverEnd) = LoopbackConnection.pair();
      final accept = _listener().accept(serverEnd);
      final client = await connectSession(clientEnd, schemaHash: 0xabc);
      final server = (await accept)!;
      expect(client.resumeToken, hasLength(16));
      expect(server.resumeToken, client.resumeToken);
      expect(client.resumed, isFalse);
      expect(server.resumed, isFalse);
    });

    test('a client that dropped comes back as the same peer', () async {
      final listener = _listener();
      final (c1, s1) = LoopbackConnection.pair();
      final f1 = listener.accept(s1);
      final first = await connectSession(c1, schemaHash: 0xabc);
      await f1;
      // Another client takes the next id meanwhile.
      final (c2, s2) = LoopbackConnection.pair();
      final f2 = listener.accept(s2);
      final other = await connectSession(c2, schemaHash: 0xabc);
      await f2;
      await first.close();
      await first.done;

      final (c3, s3) = LoopbackConnection.pair();
      final f3 = listener.accept(s3);
      final again = await connectSession(
        c3,
        schemaHash: 0xabc,
        resumeToken: first.resumeToken,
      );
      final server = (await f3)!;
      expect(first.peerId, 2);
      expect(other.peerId, 3);
      expect(again.peerId, 2);
      expect(again.resumed, isTrue);
      expect(server.resumed, isTrue);
      expect(again.resumeToken, first.resumeToken);
    });

    test('resuming ends an earlier connection that is still open', () async {
      final listener = _listener();
      final (c1, s1) = LoopbackConnection.pair();
      final f1 = listener.accept(s1);
      final first = await connectSession(c1, schemaHash: 0xabc);
      final firstServer = (await f1)!;

      final order = <String>[];
      unawaited(firstServer.done.whenComplete(() => order.add('left')));
      final (c2, s2) = LoopbackConnection.pair();
      final f2 = listener.accept(s2).then((s) {
        order.add('joined');
        return s;
      });
      final again = await connectSession(
        c2,
        schemaHash: 0xabc,
        resumeToken: first.resumeToken,
      );
      await f2;
      expect(again.peerId, first.peerId);
      expect(again.resumed, isTrue);
      expect(firstServer.isOpen, isFalse);
      expect(order, ['left', 'joined']);
    });

    test('a token past the window connects as a new peer', () async {
      var now = 0;
      final listener = SessionListener(
        schemaHash: 0xabc,
        tickRate: 30,
        currentTick: () => 0,
        resumeWindow: const Duration(seconds: 10),
        now: () => now,
      );
      Future<Session> connect({Uint8List? token}) async {
        final (clientEnd, serverEnd) = LoopbackConnection.pair();
        final accept = listener.accept(serverEnd);
        final session = await connectSession(
          clientEnd,
          schemaHash: 0xabc,
          resumeToken: token,
        );
        await accept;
        return session;
      }

      final first = await connect();
      await first.close();
      await first.done;
      await Future<void>.delayed(Duration.zero);

      now = 9 * 1000000;
      final inTime = await connect(token: first.resumeToken);
      expect(inTime.peerId, first.peerId);
      await inTime.close();
      await inTime.done;
      await Future<void>.delayed(Duration.zero);

      now += 11 * 1000000;
      final tooLate = await connect(token: first.resumeToken);
      expect(tooLate.peerId, isNot(first.peerId));
      expect(tooLate.resumed, isFalse);
      expect(tooLate.resumeToken, isNot(first.resumeToken));
    });

    test('an unknown token connects as a new peer', () async {
      final (clientEnd, serverEnd) = LoopbackConnection.pair();
      final accept = _listener().accept(serverEnd);
      final client = await connectSession(
        clientEnd,
        schemaHash: 0xabc,
        resumeToken: Uint8List.fromList(List.filled(16, 7)),
      );
      await accept;
      expect(client.peerId, 2);
      expect(client.resumed, isFalse);
    });

    test('a zero window hands out no token', () async {
      final (clientEnd, serverEnd) = LoopbackConnection.pair();
      final accept = SessionListener(
        schemaHash: 0xabc,
        tickRate: 30,
        currentTick: () => 0,
        resumeWindow: Duration.zero,
      ).accept(serverEnd);
      final client = await connectSession(clientEnd, schemaHash: 0xabc);
      await accept;
      expect(client.resumeToken, isEmpty);
    });

    test('a hello without the resume field is still accepted', () async {
      final (clientEnd, serverEnd) = LoopbackConnection.pair();
      final accept = _listener().accept(serverEnd);
      final reply = clientEnd.messages.first;
      // The hello an earlier client sends, ending at the auth token.
      clientEnd.send(
        Channel.reliable,
        Uint8List.fromList([0x01, 0x01, 0xbc, 0x0a, 0x00, 0x00, 0x00]),
      );
      expect((await reply).payload.first, FrameKind.accept);
      expect(await accept, isNotNull);
    });

    test('an accept without the resume fields is still read', () async {
      final (clientEnd, serverEnd) = LoopbackConnection.pair();
      // An earlier server, answering any hello with a four-field accept.
      final sub = serverEnd.messages.listen((_) {
        serverEnd.send(
          Channel.reliable,
          Uint8List.fromList([0x02, 0x05, 0x1e, 0x00, 0x00]),
        );
      });
      final client = await connectSession(clientEnd, schemaHash: 0xabc);
      expect(client.peerId, 5);
      expect(client.resumeToken, isEmpty);
      expect(client.resumed, isFalse);
      await sub.cancel();
      await client.close();
    });
  });
}
