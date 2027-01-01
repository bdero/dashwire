import 'dart:async';
import 'dart:math';
import 'dart:typed_data';

import '../time/net_clock.dart';
import '../transport/transport.dart';
import '../wire/byte_reader.dart';
import '../wire/byte_writer.dart';
import 'protocol.dart';

/// The server rejected a connection during handshake.
final class SessionRejected implements Exception {
  SessionRejected(this.code, this.reason, {this.differences = const []});

  /// A [RejectCode] value.
  final int code;
  final String reason;

  /// For a schema mismatch, what differs between this client's schema and
  /// the server's, one phrase each. Empty unless both ends gave their
  /// schema parts.
  final List<String> differences;

  @override
  String toString() => 'SessionRejected($code, $reason)';
}

/// An established session over a [WireConnection].
///
/// Adds peer identity, the server tick timeline, and ping-based clock sync
/// on top of a raw connection. App payloads ride [FrameKind.app] frames.
final class Session {
  Session._(
    this._conn, {
    required this.peerId,
    required this.tickRate,
    required NowMicros now,
    required this.resumeToken,
    required this.resumed,
    NetClock? clock,
    int Function()? currentTick,
    NowMicros? serverNow,
  }) : _now = now,
       _clock = clock,
       _currentTick = currentTick,
       _serverNow = serverNow {
    _conn.done.whenComplete(_onClosed);
  }

  final WireConnection _conn;

  /// This end's peer id on a client session, the remote client's peer id on
  /// a server-side session. The server is always peer [serverPeerId].
  final int peerId;

  final int tickRate;

  /// What lets this client come back as the same peer after its connection
  /// drops, by passing it to [connectSession]. Empty when the server holds
  /// no seats.
  ///
  /// Whoever has it can take this peer's place, so keep it off an
  /// unencrypted wire where that matters.
  final Uint8List resumeToken;

  /// Whether this session took over the peer id of an earlier one.
  final bool resumed;

  final NowMicros _now;
  final NetClock? _clock;
  final int Function()? _currentTick;
  final NowMicros? _serverNow;
  final _app = StreamController<NetMessage>();
  Timer? _pingTimer;

  static const int serverPeerId = 1;

  /// Clock sync against the server. Present on client sessions only.
  NetClock get clock =>
      _clock ?? (throw StateError('server sessions have no clock'));

  /// The time this session runs on, in microseconds. [clock] was sampled on
  /// it, so anything asking [clock] about a moment must read that moment
  /// here.
  int nowMicros() => _now();

  bool get isClient => _clock != null;
  bool get isOpen => _conn.isOpen;

  /// Whether the connection under this session never loses, duplicates, or
  /// reorders a payload. See [WireConnection.isLossless].
  bool get isLossless => _conn.isLossless;

  /// App payloads received from the remote end.
  Stream<NetMessage> get appMessages => _app.stream;

  Future<void> get done => _conn.done;

  /// Sends an app payload on [channel].
  void sendApp(Channel channel, Uint8List payload) {
    final w = ByteWriter(payload.length + 1)
      ..writeU8(FrameKind.app)
      ..writeBytes(payload);
    _conn.send(channel, w.toBytes());
  }

  void _startPings(Duration interval) {
    _sendPing();
    _pingTimer = Timer.periodic(interval, (_) => _sendPing());
  }

  void _sendPing() {
    if (!_conn.isOpen) return;
    final w = ByteWriter(12)
      ..writeU8(FrameKind.ping)
      ..writeVarUint(_now());
    _conn.send(Channel.unreliable, w.toBytes());
  }

  void _handleFrame(NetMessage message) {
    final r = ByteReader(message.payload);
    switch (r.readU8()) {
      case FrameKind.app:
        _app.add(NetMessage(message.channel, r.readBytes(r.remaining)));
      case FrameKind.ping:
        final clientSend = r.readVarUint();
        final w = ByteWriter(24)
          ..writeU8(FrameKind.pong)
          ..writeVarUint(clientSend)
          ..writeVarUint(_serverNow?.call() ?? _now())
          ..writeVarUint(_currentTick?.call() ?? 0);
        if (_conn.isOpen) _conn.send(Channel.unreliable, w.toBytes());
      case FrameKind.pong:
        final clientSend = r.readVarUint();
        final serverMicros = r.readVarUint();
        final serverTick = r.readVarUint();
        _clock?.addSample(
          clientSendMicros: clientSend,
          clientReceiveMicros: _now(),
          serverMicros: serverMicros,
          serverTick: serverTick,
        );
      default:
      // Unknown frames are ignored for forward compatibility.
    }
  }

  void _onClosed() {
    _pingTimer?.cancel();
    if (!_app.isClosed) _app.close();
  }

  Future<void> close() => _conn.close();
}

/// Opens a client session over [conn].
///
/// Sends the hello, waits for accept/reject, then starts periodic pings that
/// feed [Session.clock]. Throws [SessionRejected] or [TimeoutException].
/// Give [schemaParts] to have a schema mismatch name what differs, and the
/// [Session.resumeToken] of a session that dropped as [resumeToken] to come
/// back as the same peer. A token the server no longer holds connects as a
/// new peer.
Future<Session> connectSession(
  WireConnection conn, {
  required int schemaHash,
  SchemaParts schemaParts = const {},
  Uint8List? authToken,
  Duration timeout = const Duration(seconds: 5),
  Uint8List? resumeToken,
  Duration pingInterval = const Duration(milliseconds: 250),
  NowMicros now = defaultNowMicros,
}) async {
  final hello = encodeHello(
    schemaHash: schemaHash,
    authToken: authToken ?? const [],
    resumeToken: resumeToken ?? const [],
  );

  final accepted = Completer<Session>();
  final helloSentAt = now();
  Session? session;

  final sub = conn.messages.listen(
    (message) {
      if (accepted.isCompleted) {
        session?._handleFrame(message);
        return;
      }
      final r = ByteReader(message.payload);
      switch (r.readU8()) {
        case FrameKind.accept:
          final peerId = r.readVarUint();
          final tickRate = r.readVarUint();
          final serverTick = r.readVarUint();
          final serverMicros = r.readVarUint();
          // An older server stops here.
          final seat = r.remaining > 0
              ? r.readLengthPrefixedBytes()
              : Uint8List(0);
          final resumed = r.remaining > 0 && r.readU8() == 1;
          final clock = NetClock(tickRate: tickRate)
            ..addSample(
              clientSendMicros: helloSentAt,
              clientReceiveMicros: now(),
              serverMicros: serverMicros,
              serverTick: serverTick,
            );
          session = Session._(
            conn,
            peerId: peerId,
            tickRate: tickRate,
            now: now,
            resumeToken: seat,
            resumed: resumed,
            clock: clock,
          );
          accepted.complete(session);
        case FrameKind.reject:
          final code = r.readU8();
          var reason = r.readString();
          var differences = const <String>[];
          final serverParts = readRejectParts(r);
          if (schemaParts.isNotEmpty && serverParts.isNotEmpty) {
            differences = describeSchemaDifferences(schemaParts, serverParts);
            if (differences.isNotEmpty) {
              const shown = 8;
              final more = differences.length - shown;
              reason = [
                reason,
                ...differences.take(shown),
                if (more > 0) 'and $more more',
              ].join(', ');
            }
          }
          accepted.completeError(
            SessionRejected(code, reason, differences: differences),
          );
        default:
        // Pre-accept frames of other kinds are ignored.
      }
    },
    onDone: () {
      if (!accepted.isCompleted) {
        accepted.completeError(
          StateError('connection closed during handshake'),
        );
      }
    },
  );

  conn.send(Channel.reliable, hello);
  try {
    final result = await accepted.future.timeout(timeout);
    result._startPings(pingInterval);
    return result;
  } catch (_) {
    await sub.cancel();
    await conn.close();
    rethrow;
  }
}

/// A peer id held for a client, while it is connected and for the resume
/// window after.
class _Seat {
  _Seat(this.peerId);

  final int peerId;
  Session? session;
  int freedAtMicros = 0;
}

/// Accepts client sessions on the server side of connections.
final class SessionListener {
  SessionListener({
    required this.schemaHash,
    this.schemaParts = const {},
    required this.tickRate,
    required int Function() currentTick,
    FutureOr<bool> Function(Uint8List token)? verifyToken,
    this.resumeWindow = const Duration(seconds: 30),
    NowMicros now = defaultNowMicros,
  }) : _currentTick = currentTick,
       _verifyToken = verifyToken,
       _now = now;

  final int schemaHash;

  /// The schema behind [schemaHash], part by part. Sent to a client refused
  /// for a schema mismatch, so it can name what differs.
  final SchemaParts schemaParts;
  final int tickRate;

  /// How long a client's peer id is kept for it after its connection ends.
  /// A client that returns in time with its [Session.resumeToken] gets the
  /// same peer id. Zero hands out no tokens.
  final Duration resumeWindow;

  final int Function() _currentTick;
  final FutureOr<bool> Function(Uint8List token)? _verifyToken;
  final NowMicros _now;
  int _nextPeerId = Session.serverPeerId + 1;
  final Map<String, _Seat> _seats = {};
  final Random _random = Random.secure();

  /// Forgets the seats nobody came back for.
  void _expireSeats() {
    final cutoff = _now() - resumeWindow.inMicroseconds;
    _seats.removeWhere(
      (_, seat) => seat.session == null && seat.freedAtMicros < cutoff,
    );
  }

  /// Performs the server side of the handshake on [conn].
  ///
  /// Returns the established session, or null when the client was rejected
  /// (mismatched version/schema, failed auth, timeout); the connection is
  /// closed in that case.
  Future<Session?> accept(
    WireConnection conn, {
    Duration timeout = const Duration(seconds: 5),
  }) async {
    final result = Completer<Session?>();
    Session? session;

    Future<void> reject(
      int code,
      String reason, {
      SchemaParts parts = const {},
    }) async {
      if (conn.isOpen) {
        conn.send(Channel.reliable, encodeReject(code, reason, parts));
      }
      await conn.close();
      if (!result.isCompleted) result.complete(null);
    }

    final sub = conn.messages.listen(
      (message) async {
        if (result.isCompleted) {
          session?._handleFrame(message);
          return;
        }
        final r = ByteReader(message.payload);
        if (r.readU8() != FrameKind.hello) return;
        final version = r.readVarUint();
        if (version != protocolVersion) {
          await reject(
            RejectCode.versionMismatch,
            'protocol $version, expected $protocolVersion',
          );
          return;
        }
        final clientSchema = r.readU32();
        if (clientSchema != schemaHash) {
          await reject(
            RejectCode.schemaMismatch,
            'schema hash mismatch',
            parts: schemaParts,
          );
          return;
        }
        final token = r.readLengthPrefixedBytes();
        if (_verifyToken != null && !await _verifyToken(token)) {
          await reject(RejectCode.authFailed, 'auth failed');
          return;
        }
        // An older client stops before the resume token.
        var seatToken = r.remaining > 0
            ? r.readLengthPrefixedBytes()
            : Uint8List(0);
        _expireSeats();
        var seat = seatToken.isEmpty
            ? null
            : _seats[String.fromCharCodes(seatToken)];
        final resumed = seat != null;
        if (seat != null) {
          // The earlier connection may not know it is dead yet. End it, and
          // let its leave handlers run before this one joins.
          final earlier = seat.session;
          if (earlier != null) {
            await earlier.close();
            await earlier.done;
          }
        } else if (resumeWindow > Duration.zero) {
          seatToken = Uint8List.fromList(
            List.generate(16, (_) => _random.nextInt(256)),
          );
          seat = _seats[String.fromCharCodes(seatToken)] = _Seat(_nextPeerId++);
        } else {
          seatToken = Uint8List(0);
        }
        if (!conn.isOpen) {
          if (!result.isCompleted) result.complete(null);
          return;
        }
        final peerId = seat?.peerId ?? _nextPeerId++;
        conn.send(
          Channel.reliable,
          encodeAccept(
            peerId: peerId,
            tickRate: tickRate,
            serverTick: _currentTick(),
            serverMicros: _now(),
            resumeToken: seatToken,
            resumed: resumed,
          ),
        );
        final accepted = session = Session._(
          conn,
          peerId: peerId,
          tickRate: tickRate,
          now: _now,
          resumeToken: seatToken,
          resumed: resumed,
          currentTick: _currentTick,
          serverNow: _now,
        );
        if (seat != null) {
          seat.session = accepted;
          final held = seat;
          unawaited(
            accepted.done.whenComplete(() {
              if (!identical(held.session, accepted)) return;
              held
                ..session = null
                ..freedAtMicros = _now();
            }),
          );
        }
        result.complete(accepted);
      },
      onDone: () {
        if (!result.isCompleted) result.complete(null);
      },
    );

    try {
      return await result.future.timeout(timeout);
    } on TimeoutException {
      await sub.cancel();
      await conn.close();
      return null;
    }
  }
}
