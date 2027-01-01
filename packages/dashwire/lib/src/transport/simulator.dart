import 'dart:async';
import 'dart:collection';
import 'dart:math';
import 'dart:typed_data';

import '../time/net_clock.dart';
import 'transport.dart';

/// Network conditions injected by [SimulatorConnection].
final class SimulatedConditions {
  const SimulatedConditions({
    this.latency = Duration.zero,
    this.jitter = Duration.zero,
    this.unreliableLoss = 0,
    this.unreliableDuplicate = 0,
    this.seed = 0,
  }) : assert(unreliableLoss >= 0 && unreliableLoss < 1),
       assert(unreliableDuplicate >= 0 && unreliableDuplicate < 1);

  /// One-way delivery delay. Wrapping one end of a pair yields a round trip
  /// of twice this.
  final Duration latency;

  /// Uniform random delay added per delivery, in [0, jitter].
  final Duration jitter;

  /// Drop probability per unreliable payload, applied per direction.
  final double unreliableLoss;

  /// Duplicate probability per unreliable payload.
  final double unreliableDuplicate;

  /// Seed for the deterministic random stream.
  final int seed;
}

/// Time for [SimulatorConnection]s that moves only when its owner says.
///
/// Deliveries wait until [advance] or [elapse] reaches them, so a test of a
/// slow or lossy link takes no real time and gives the same result each run.
/// A connection closed with deliveries pending finishes once they come due.
final class ManualSimulatorClock {
  int _nowMicros = 0;
  int _scheduled = 0;

  /// Pending deliveries, soonest first, ties in the order they were queued.
  final List<(int, int, void Function())> _queue = [];

  /// Microseconds this clock has been advanced. Has the [NowMicros] shape,
  /// so a session or a [NetClock] can be given the same time.
  int nowMicros() => _nowMicros;

  void _schedule(int atMicros, void Function() callback) {
    final entry = (atMicros, _scheduled++, callback);
    var i = _queue.length;
    while (i > 0 && _queue[i - 1].$1 > atMicros) {
      i--;
    }
    _queue.insert(i, entry);
  }

  /// Moves time forward by [duration] and runs every delivery that came due.
  ///
  /// Stream listeners hear of a delivery only once the caller yields, so
  /// anything they send in answer is timed from the end of this call. Use
  /// [elapse] when that matters.
  void advance(Duration duration) {
    final target = _nowMicros + duration.inMicroseconds;
    while (_queue.isNotEmpty && _queue.first.$1 <= target) {
      final (at, _, callback) = _queue.removeAt(0);
      if (at > _nowMicros) _nowMicros = at;
      callback();
    }
    _nowMicros = target;
  }

  /// Advances by [duration] in [step]s, yielding to the event loop after
  /// each so listeners run and their replies are timed from that step.
  Future<void> elapse(
    Duration duration, {
    Duration step = const Duration(milliseconds: 1),
  }) async {
    assert(step > Duration.zero);
    var left = duration.inMicroseconds;
    while (left > 0) {
      final micros = min(left, step.inMicroseconds);
      advance(Duration(microseconds: micros));
      left -= micros;
      await Future<void>.delayed(Duration.zero);
    }
  }
}

/// Wraps a [WireConnection] and degrades it.
///
/// Outbound sends and inbound deliveries are delayed by latency plus jitter;
/// unreliable payloads are additionally dropped or duplicated. Reliable
/// payloads are never lost and their ordering is preserved (delivery times
/// are clamped monotonic), matching what a real reliable channel guarantees.
///
/// Delays run on real timers unless a [ManualSimulatorClock] is given.
final class SimulatorConnection implements WireConnection {
  SimulatorConnection(
    this._inner,
    this.conditions, {
    ManualSimulatorClock? clock,
  }) : _clock = clock,
       _random = Random(conditions.seed) {
    _sub = _inner.messages.listen(
      (message) => _schedule(message.channel, () {
        if (!_messages.isClosed) _messages.add(message);
      }),
      onDone: _drainThenClose,
    );
    _inner.done.whenComplete(() {});
  }

  final WireConnection _inner;
  final SimulatedConditions conditions;
  final ManualSimulatorClock? _clock;
  final Random _random;
  final _messages = StreamController<NetMessage>();
  late final StreamSubscription<NetMessage> _sub;
  int _pending = 0;
  bool _inboundDone = false;
  final _done = Completer<void>();
  int _lastReliableOutMicros = 0;
  int _lastReliableInMicros = 0;

  /// Reliable deliveries not yet made, in send order, one queue a direction.
  final Queue<void Function()> _reliableOut = Queue();
  final Queue<void Function()> _reliableIn = Queue();

  @override
  bool get isOpen => _inner.isOpen;

  /// True only over a lossless wire with no loss, duplication, or jitter
  /// configured, since jitter reorders unreliable payloads.
  @override
  bool get isLossless =>
      _inner.isLossless &&
      conditions.unreliableLoss == 0 &&
      conditions.unreliableDuplicate == 0 &&
      conditions.jitter == Duration.zero;

  @override
  Stream<NetMessage> get messages => _messages.stream;

  @override
  Future<void> get done => _done.future;

  int _delayMicros() {
    final jitter = conditions.jitter.inMicroseconds;
    return conditions.latency.inMicroseconds +
        (jitter == 0 ? 0 : _random.nextInt(jitter + 1));
  }

  /// Runs [deliver] after the simulated delay, at most once per call.
  ///
  /// Reliable deliveries are clamped so they never overtake an earlier
  /// reliable delivery in the same direction. [outbound] picks which
  /// direction's clamp to use.
  void _schedule(
    Channel channel,
    void Function() deliver, {
    bool outbound = false,
  }) {
    if (channel == Channel.unreliable) {
      if (_random.nextDouble() < conditions.unreliableLoss) return;
      if (_random.nextDouble() < conditions.unreliableDuplicate) {
        _schedule(Channel.unreliable, deliver, outbound: outbound);
      }
    }
    final clock = _clock;
    final now = clock?.nowMicros() ?? defaultNowMicros();
    var at = now + _delayMicros();
    if (channel == Channel.reliable) {
      if (outbound) {
        at = _lastReliableOutMicros = max(at, _lastReliableOutMicros);
      } else {
        at = _lastReliableInMicros = max(at, _lastReliableInMicros);
      }
    }
    // Real timers round to the millisecond, so two of them set a few
    // microseconds apart can fire in either order. Each reliable timer
    // therefore makes the oldest delivery still waiting, not its own.
    final Queue<void Function()>? inOrder = channel == Channel.reliable
        ? (outbound ? _reliableOut : _reliableIn)
        : null;
    inOrder?.add(deliver);
    _pending++;
    void run() {
      _pending--;
      (inOrder?.removeFirst() ?? deliver)();
      if (_inboundDone && _pending == 0) _drainThenClose();
    }

    if (clock != null) {
      clock._schedule(at, run);
    } else {
      Timer(Duration(microseconds: at - now), run);
    }
  }

  @override
  void send(Channel channel, Uint8List payload) {
    if (!_inner.isOpen) throw StateError('send on a closed connection');
    final copy = Uint8List.fromList(payload);
    _schedule(channel, () {
      if (_inner.isOpen) _inner.send(channel, copy);
    }, outbound: true);
  }

  void _drainThenClose() {
    _inboundDone = true;
    if (_pending > 0) return;
    if (!_messages.isClosed) _messages.close();
    if (!_done.isCompleted) _done.complete();
  }

  @override
  Future<void> close() async {
    await _inner.close();
    await _sub.cancel();
    _drainThenClose();
  }
}
