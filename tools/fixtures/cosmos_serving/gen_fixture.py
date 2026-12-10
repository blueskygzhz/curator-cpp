#!/usr/bin/env python3
"""Generates tests/fixtures/cosmos_serving_fixture.txt by running the upstream run_pipeline in SERVING mode.

Development-time only. The C++ runtime never runs Python; the committed fixture is replayed round by round by
tests/cosmos_xenna_serving_test.cc. Upstream: cosmos-xenna 0.2.0, streaming.run_pipeline with
execution_mode=SERVING (cosmos_xenna/pipelines/private/streaming.py lines 589-832; the serving branches are 697-709,
723-727 and 799-801) and the ServingQueues of specs.py (lines 463-469), together with the Queue, the Autoscaler and the
ActorPool the loop drives. The loop itself is the upstream code, unmodified. The SERVING and STREAMING scenarios both
use streaming.run_pipeline, as pipelines.py lines 492-493 dispatch SERVING there.

Run from the repository root (needs the cosmos_xenna 0.2.0 package and its ray/attrs dependencies):

    python3 tools/fixtures/cosmos_serving/gen_fixture.py > tests/fixtures/cosmos_serving_fixture.txt

Feasibility: no Ray cluster is needed. Only the Ray boundary, the clock and the two queues are replaced, in-process,
as in tools/fixtures/cosmos_pipeline_loop/gen_fixture.py:

  * ray.put / ray.get / ray.wait / ray.kill / ray.cancel: a fake object store (see Store). A sink value is the output
    reference itself: ray.get returns it, and the sink records its id.
  * The source is a scripted queue (FakeSource). Its get(block=False) returns the next item, raises queue.Empty when
    nothing is queued, and returns None for the stop item (the upstream termination signal). The script is the
    arrival list of the scenario: at the end of round r the k items of the arrival (r, k) are queued (round -1: before
    the loop). The stop item is queued at the end of the stop round. Item values are integers numbered in queue order,
    after the input values 1..input.
  * The sink (FakeSink) records the id of every reference it is given, in order.
  * NodeAffinitySchedulingStrategy accepts any node name (the real one validates a Ray node id).
  * stage_worker.StageWorker is replaced by a fake whose .options(...).remote(...) returns a handle.
  * ray.util.metrics.Gauge / Counter (no metrics agent) and streaming.monitoring.PipelineMonitor (a no-op context
    manager whose update() returns False). The monitor and the loop metrics only log.
  * time.time() of the streaming, actor_pool and timing modules is one simulated clock, SimClock. time.sleep
    advances it, and so does the round boundary (dt_ms per round). Nothing else moves it.
  * ThreadPoolExecutor(max_workers=1) is a deferred executor: a submitted autoscale job is due exec_delay rounds after
    its submission and runs at the end of the first round at which it is due.
  * The round boundary is the call timing.RateLimiter.sleep() makes at the end of each iteration of the loop (line
    821). The subclass calls the upstream sleep, then reads the loop's locals from the caller's frame, records one line,
    moves the arrivals, runs the deferred executor, advances the clock by one round, and completes the Ray side of the
    round. A round that ends by the stop item never reaches the boundary, as upstream's break skips it.

Determinism. Every scenario seeds the module-level random (random.shuffle in Queue.maybe_get_batch) with its own seed.
Every container the loop reads is ordered, and the times are written as integer milliseconds. The Rust allocator
keeps workers and nodes in HashMap, so each scenario has one node and every stage has a fixed worker count (num_workers),
as in the loop fixture. Regenerating with other PYTHONHASHSEED values gives the same bytes (checked with two seeds).

Operation grammar (the fixture is a list of lines):

    scenario <index> stages=<n> nodes=<cpus,...> input=<N> batch=<b,...> slots=<s,...> fixed=<w,...>
             cpus10=<c,...> window_ms=<ms> min_points=<k> interval_ms=<ms> mult_pct=<p> lower=<k> steal=<0|1>
             poll=<k> lifetime_m=<m> restart_m=<m> return_last=<0|1> latency=<L> dt_ms=<ms> exec_delay=<D>
             seed=<S> mode=<serving|streaming> sink=<0|1> arrive=<r:k,...|-> stop=<r|->
                                    the scenario: run_pipeline is called with this spec. mode selects SERVING or STREAMING
                                    (the config's execution_mode). sink=1 gives serving_queues (the sink, and the source
                                    in SERVING mode). arrive lists the arrivals (r is the round at whose end the k items
                                    are queued; -1 is before the loop). stop is the round at whose end the stop item is
                                    queued, or '-'.
    r=<round> t=<ms> ap=<0|1> done=<d,...> in=<n> q=<n,...> out=<n> pools=<p;...> got=<v|-> sink=<ids,...|->
                                    one line per round, written at the end of the round (the point where the upstream
                                    loop calls rate_limiter.sleep()). done holds stage_is_dones; in is len(input_queue);
                                    q holds len of each stage queue; out is len(queues[-1]); ap is 1 while an autoscale
                                    calculation is pending. Each p is slots:ready:pending:used:taskqueue:completed:
                                    completed_total:groups:alloc for one pool. got is the item the source returned in
                                    this round ('-' for none). sink holds the ids the sink received in this round.
    end hooks=<rounds> returned=<0|1> outputs=<ids,...|-> sunk=<n> stopped=<0|1>
                                    after run_pipeline returns: the number of rounds, whether it returned the last-stage
                                    outputs, the ids of the returned references in order, the total number of sink puts,
                                    and whether the source delivered the stop item.
    end hooks=<rounds> error=assert
                                    run_pipeline raised AssertionError (SERVING without serving_queues, streaming.py
                                    line 699). Only that case raises.

Coverage: the statements of run_pipeline (and of its comprehensions) that the scenarios reach are recorded with
sys.settrace, as are the autoscaler and pool events in REQUIRED_COUNTERS. The run fails (GeneratorError) when a
statement is not reached, except the monitor log body (PipelineMonitor is a no-op here) and the unreachable elif at
line 778, or when a counter stays at zero.
"""

import collections
import dis
import math
import queue as python_queue
import random
import sys
from types import SimpleNamespace

import ray
import ray.util.scheduling_strategies as _scheduling_strategies

from cosmos_xenna.pipelines.private import monitoring, resources, specs, streaming
from cosmos_xenna.ray_utils import actor_pool, stage_worker
from cosmos_xenna.utils import timing

EXPECTED_UPSTREAM_VERSION = "0.2.0"
GENERATOR_SEED = 20261210
MAX_ROUNDS = 6000
BATCHES = [1, 2, 3, 4, 5]
SLOTS = [1, 2, 3]
CPUS_TENTHS = [5, 10, 15, 20]
NODE_CPUS = [4, 6, 8, 12, 16, 24, 32]
INTERVALS_MS = [500, 1000, 2000, 5000, 180000]
WINDOWS_MS = [10000, 180000]
MULTIPLIERS_PCT = [100, 150, 50]
LOWER_BOUNDS = [1, 2, 8]
POLLS = [8, 2]
DT_MS = [250, 500, 1000]
LATENCIES = [1, 2, 3]
EXEC_DELAYS = [0, 1, 2]
GAPS = [1, 2, 5, 40, 150]

# Scenario kinds, in catalogue order, with how many of each. serving-*: SERVING mode; *-no-sink: serving_queues None.
CATALOGUE = [
    ("serving-batched", 24),
    ("serving-idle", 3),
    ("serving-no-sink", 3),
    ("serving-restart", 1),
    ("streaming-sink", 6),
    ("streaming-no-sink", 2),
    ("streaming-restart", 1),
]

# Counters of the upstream events the scenarios must reach (line-level branches are checked by check_coverage).
REQUIRED_COUNTERS = ["applied", "apply_pending", "start_skipped_pending", "steal_ok", "restart", "pool_stop",
                     "serving_item", "serving_empty", "serving_stop", "sink_put", "serving_error"]

COUNTERS = {}


def count(name):
    COUNTERS[name] = COUNTERS.get(name, 0) + 1


class GeneratorError(RuntimeError):
    """A mistake in this generator (not an upstream behaviour)."""


class Lcg:
    """A 32-bit linear congruential generator. Only used to draw the scenario catalogue."""

    def __init__(self, seed):
        self.state = seed & 0xFFFFFFFF

    def next(self):
        self.state = (self.state * 1664525 + 1013904223) & 0xFFFFFFFF
        return self.state >> 8

    def below(self, n):
        return self.next() % n

    def pick(self, seq):
        return seq[self.below(len(seq))]


class SimClock:
    """Stands in for the time module inside streaming, actor_pool and timing. Moves only at round boundaries."""

    now = 0.0

    @classmethod
    def time(cls):
        return cls.now

    @classmethod
    def sleep(cls, seconds):
        cls.now += seconds


class Ref:
    """ray.ObjectRef stand-in. kind is put, dyn, meta, out, setup or node_setup."""

    __slots__ = ("id", "kind", "payload")

    def __init__(self, ident, kind, payload=None):
        self.id = ident
        self.kind = kind
        self.payload = payload

    def completed(self):
        # Upstream (actor_pool.py line 1288) indexes the in-flight map by this key.
        return self


class ValueRef:
    """The result of a call that returns a plain value (cancel_task). ray.get returns the value."""

    def __init__(self, value):
        self.value = value


class Call:
    """One process_data call on an actor."""

    def __init__(self, dyn, meta, outs, key_ids, latency):
        self.dyn = dyn
        self.meta = meta
        self.outs = outs
        self.key_ids = key_ids
        self.latency = latency
        self.start_round = None
        self.start_time = None


class Actor:
    """The fake StageWorker: a FIFO of calls, one running at a time.

    Actors are not all equally fast: each actor takes (5 * handle) % 9 extra rounds per call, where handle is its
    number in creation order. Equal actors finish in lockstep and never leave a donor with a queued task while a
    receiver is idle, so work stealing would never be exercised.
    """

    def __init__(self, worker_id, node, handle_id):
        self.worker_id = worker_id
        self.node = node
        self.handle_id = handle_id
        self.extra_latency = (handle_id * 5) % 9
        self.queue = []
        self.current = None


class Job:
    """A deferred ThreadPoolExecutor job and its future."""

    def __init__(self, due, fn, args):
        self.due = due
        self.fn = fn
        self.args = args
        self.ran = False
        self.value = None
        self.error = None

    def done(self):
        return self.ran

    def result(self):
        if self.error is not None:
            raise self.error
        return self.value

    def run(self):
        self.ran = True
        try:
            self.value = self.fn(*self.args)
        except Exception as error:  # noqa: BLE001 - the upstream future stores any exception
            self.error = error


class Store:
    """The fake Ray side: references, actors, calls, setups and deferred jobs."""

    def __init__(self):
        self.next_ref = 1
        self.next_handle = 0
        self.round = 0
        self.latency = 1
        self.dt = 0.0
        self.exec_delay = 0
        self.actors = []
        self.by_handle = {}
        self.calls = {}
        self.setups = {}
        self.jobs = []

    def reset(self, latency, dt_ms, exec_delay):
        self.__init__()
        self.latency = latency
        self.dt = dt_ms / 1000.0
        self.exec_delay = exec_delay

    def new_ref(self, kind, payload=None):
        ref = Ref(self.next_ref, kind, payload)
        self.next_ref += 1
        return ref

    def create_actor(self, worker_id, node):
        self.next_handle += 1
        actor = Actor(worker_id, node, self.next_handle)
        self.actors.append(actor)
        self.by_handle[actor.handle_id] = actor
        return actor

    def kill(self, handle_id):
        actor = self.by_handle.pop(handle_id, None)
        if actor is None:
            return
        self.actors.remove(actor)
        for call in actor.queue + ([actor.current] if actor.current is not None else []):
            self.calls.pop(call.dyn.id, None)
        actor.queue = []
        actor.current = None

    def new_setup(self, kind):
        ref = self.new_ref(kind)
        self.setups[ref.id] = self.round
        return ref

    def process(self, actor, refs):
        key_ids = tuple(ref.id for ref in refs)
        dyn = self.new_ref("dyn")
        meta = self.new_ref("meta")
        outs = [self.new_ref("out") for _ in key_ids]
        call = Call(dyn, meta, outs, key_ids, self.latency + actor.extra_latency)
        meta.payload = call
        self.calls[dyn.id] = call
        actor.queue.append(call)
        return dyn

    def cancel(self, actor, refs):
        key_ids = tuple(ref.id for ref in refs)
        for index, call in enumerate(actor.queue):
            if call.key_ids == key_ids:
                del actor.queue[index]
                self.calls.pop(call.dyn.id, None)
                return True
        return False

    def is_ready(self, ref):
        if ref.kind == "dyn":
            call = self.calls.get(ref.id)
            return call is not None and call.start_round is not None and \
                self.round >= call.start_round + call.latency
        if ref.kind in ("setup", "node_setup"):
            created = self.setups.get(ref.id)
            return created is not None and self.round > created
        return False

    def progress(self):
        """Round boundary, after the round counter moved: finish and start calls, FIFO per actor."""
        for actor in self.actors:
            if actor.current is not None and self.round >= actor.current.start_round + actor.current.latency:
                actor.current = None
            if actor.current is None and actor.queue:
                call = actor.queue.pop(0)
                call.start_round = self.round
                call.start_time = SimClock.now
                actor.current = call

    def pump(self):
        """Runs the deferred jobs that are due, in submission order."""
        for job in self.jobs:
            if not job.ran and job.due <= self.round:
                job.run()
        self.jobs = [job for job in self.jobs if not job.ran]


STORE = Store()


class Serving:
    """The scripted ServingQueues of one scenario: the source's arrivals and stop item, and the sink's record."""

    def __init__(self):
        self.reset(None)

    def reset(self, sc):
        self.source = collections.deque()
        self.arrive = list(sc["arrive"]) if sc is not None else []
        self.stop = sc["stop"] if sc is not None else None
        self.next_value = sc["input"] + 1 if sc is not None else 1
        self.last_got = None
        self.round_sinks = []
        self.sunk = 0
        self.stopped = False

    def push_round(self, round_index):
        """The arrivals of one round, then its stop item. Round -1 runs before the loop; round r runs at the end of r."""
        for arrival_round, items in self.arrive:
            if arrival_round == round_index:
                for _ in range(items):
                    self.source.append(self.next_value)
                    self.next_value += 1
        if self.stop == round_index:
            self.source.append(None)


SERVING = Serving()


def fake_put(value):
    del value  # the value itself is not needed: only references flow through the loop
    return STORE.new_ref("put")


def fake_get(value):
    if isinstance(value, list):
        return [fake_get(item) for item in value]
    if isinstance(value, ValueRef):
        return value.value
    if isinstance(value, Ref):
        if value.kind == "dyn":
            call = STORE.calls.get(value.id)
            if call is None or call.start_round is None:
                raise GeneratorError("ray.get on a reference that is not finished")
            return [call.meta] + call.outs
        if value.kind == "meta":
            return build_metadata(value.payload)
        if value.kind in ("setup", "node_setup"):
            return None
        return value  # an output reference: its value is the reference (the fixture prints its id)
    raise GeneratorError("ray.get on %r" % (value,))


def build_metadata(call):
    timing_info = stage_worker.TimingInfo(process_start_time_s=call.start_time,
                                          process_end_time_s=SimClock.now)
    return stage_worker.TaskResultMetadata(
        timing=timing_info,
        failure_info=stage_worker.FailureInfo(should_process_further=True, should_restart_worker=False,
                                              failures_return_nones=False),
        task_data_info=stage_worker.TaskDataInfo(serialized_input_size=0),
        num_returns=len(call.outs),
    )


def fake_wait(refs, num_returns=None, timeout=None, fetch_local=True):
    del num_returns, timeout, fetch_local
    ready = [ref for ref in refs if STORE.is_ready(ref)]
    pending = [ref for ref in refs if not STORE.is_ready(ref)]
    return ready, pending


def fake_kill(handle):
    STORE.kill(handle.actor.handle_id)


def fake_cancel(ref):
    del ref  # the object is not cancelled in the model; a queued call is removed by cancel_task


class FakeMethod:
    def __init__(self, actor, name):
        self.actor = actor
        self.name = name

    def remote(self, *args):
        if self.name == "setup_on_node":
            return STORE.new_setup("node_setup")
        if self.name == "setup":
            return STORE.new_setup("setup")
        if self.name == "process_data":
            return STORE.process(self.actor, args[0].data_refs)
        if self.name == "cancel_task":
            return ValueRef(STORE.cancel(self.actor, args[0].data_refs))
        raise GeneratorError("unexpected actor method " + self.name)


class FakeHandle:
    """ActorHandle stand-in. The attributes name the methods the pool calls."""

    def __init__(self, actor):
        self.actor = actor
        for name in ("setup_on_node", "setup", "process_data", "cancel_task"):
            setattr(self, name, FakeMethod(actor, name))


class FakeOptions:
    def remote(self, stage_interface, params, name, metadata):
        del stage_interface, params, name
        actor = STORE.create_actor(metadata.worker_id, metadata.allocation.node)
        return FakeHandle(actor)


class FakeStageWorker:
    """stage_worker.StageWorker stand-in: .options(...) is a class attribute upstream."""

    @classmethod
    def options(cls, **kwargs):
        del kwargs
        return FakeOptions()


class FakeSource:
    """The source queue: get(block=False) returns the next item, raises queue.Empty, or returns None (stop)."""

    def get(self, block=True, timeout=None):
        if block is not False or timeout is not None:
            raise GeneratorError("upstream polls the source with get(block=False)")
        if not SERVING.source:
            count("serving_empty")
            raise python_queue.Empty()
        value = SERVING.source.popleft()
        if value is None:
            count("serving_stop")
            SERVING.stopped = True
            return None
        count("serving_item")
        SERVING.last_got = value
        return value


class FakeSink:
    """The sink queue: records the id of each output reference it is given, in order."""

    def put(self, value, block=True, timeout=None):
        if block is not True or timeout is not None:
            raise GeneratorError("upstream puts to the sink with block=True, timeout=None")
        if not isinstance(value, Ref) or value.kind != "out":
            raise GeneratorError("the sink got %r, not an output reference" % (value,))
        count("sink_put")
        SERVING.round_sinks.append(value.id)
        SERVING.sunk += 1


class FakeCounter:
    def __init__(self, *args, **kwargs):
        del args, kwargs

    def inc(self, *args, **kwargs):
        del args, kwargs


class FakeGauge(FakeCounter):
    def set(self, *args, **kwargs):
        del args, kwargs


class FakeNodeAffinity:
    def __init__(self, node_id, soft):
        self.node_id = node_id
        self.soft = soft


class FakeMonitor:
    """PipelineMonitor stand-in. Only logs upstream; update() returns False, so no log is written."""

    def __init__(self, *args, **kwargs):
        del args, kwargs

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        del exc_type, exc_value, traceback
        return False

    def update(self, *args, **kwargs):
        del args, kwargs
        return False


class FakeJobFuturesExecutor:
    """concurrent.futures.ThreadPoolExecutor stand-in: jobs run at a round boundary, not at submit."""

    def __init__(self, max_workers=1):
        del max_workers

    def submit(self, fn, *args):
        job = Job(STORE.round + STORE.exec_delay, fn, args)
        STORE.jobs.append(job)
        return job

    def shutdown(self, wait=True):
        del wait


class RoundRateLimiter(timing.RateLimiter):
    """timing.RateLimiter with the round boundary. sleep() is called once per loop iteration (line 821)."""

    def sleep(self):
        super().sleep()
        round_end(sys._getframe(1).f_locals)  # the caller is run_pipeline


def fmt_ms(seconds):
    return int(math.floor(seconds * 1000.0 + 0.5))


def format_round(round_index, frame):
    pools = frame["pools"]
    queues = frame["queues"]
    allocator = frame["worker_allocator"]
    autoscaler = frame["autoscaler"]
    dones = ",".join("1" if done else "0" for done in frame["stage_is_dones"])
    pool_fields = []
    for pool in pools:
        pool_fields.append(":".join(str(value) for value in (
            pool.slots_per_actor,
            pool.num_ready_actors,
            pool.num_pending_actors,
            pool.num_used_slots,
            len(pool._task_queue),
            len(pool._completed_tasks),
            pool._num_completed_tasks,
            len(pool._worker_groups),
            len(allocator.get_workers_in_stage(pool.name)),
        )))
    queue_fields = ",".join(str(len(queue)) for queue in queues)
    pending = 1 if autoscaler._autoscale_future is not None else 0
    got = "-" if SERVING.last_got is None else str(SERVING.last_got)
    sunk = ",".join(str(ident) for ident in SERVING.round_sinks) if SERVING.round_sinks else "-"
    return "r=%d t=%d ap=%d done=%s in=%d q=%s out=%d pools=%s got=%s sink=%s" % (
        round_index, fmt_ms(SimClock.now), pending, dones, len(frame["input_queue"]), queue_fields,
        len(queues[-1]) if queues else 0, ";".join(pool_fields), got, sunk)


ROUND_LINES = []


def round_end(frame):
    if STORE.round >= MAX_ROUNDS:
        raise GeneratorError("the loop did not finish within %d rounds" % MAX_ROUNDS)
    ROUND_LINES.append(format_round(STORE.round, frame))
    SERVING.last_got = None
    SERVING.round_sinks = []
    STORE.pump()
    SimClock.now += STORE.dt
    SERVING.push_round(STORE.round)  # the arrivals of this round are polled in the next one
    STORE.round += 1
    STORE.progress()


# ---------------------------------------------------------------------------
# Scenario catalogue
# ---------------------------------------------------------------------------


def split_total(total, parts):
    """total split into parts positive sizes, the larger ones first."""
    base, extra = divmod(total, parts)
    return [base + 1 if index < extra else base for index in range(parts)]


def make_scenario(index, kind, lcg):
    mode = "serving" if kind.startswith("serving") else "streaming"
    sink = 0 if kind.endswith("no-sink") else 1
    restart = kind.endswith("restart")
    stages = 1 if restart else (1, 2, 3)[index % 3]
    steal = 0 if restart else index % 2
    batch = [lcg.pick(BATCHES) for _ in range(stages)]
    slots = [lcg.pick([2, 3]) if steal else lcg.pick(SLOTS) for _ in range(stages)]
    fixed = [(2 + lcg.below(2)) if steal else (1 + lcg.below(3)) for _ in range(stages)]
    cpus = [lcg.pick(CPUS_TENTHS) for _ in range(stages)]
    node_cpus = [lcg.pick(NODE_CPUS)]
    # _verify_enough_resources: each stage needs cpus * num_workers CPUs (tenths here).
    needed_tenths = sum(c * w for c, w in zip(cpus, fixed))
    spare_tenths = 40 if steal else 0  # room for an autoscaled stage to grow
    while sum(node_cpus) * 10 < needed_tenths + spare_tenths:
        node_cpus[0] += 4
    arrive = []
    stop = None
    total_input = 0
    if restart:
        # worker_max_lifetime_m is one minute and a round is one second: the pipeline must run for more than a minute
        # with an actor that is ready, so the restart path (remove + add of the same group) is taken.
        batch = [1]
        fixed = [1]
        cpus = cpus[:1]
        lifetime_m = 1
        dt_ms = 1000
        latency = 3
        if mode == "serving":
            arrive = [(-1, 5), (40, 5), (95, 5)]
            stop = 130
        else:
            total_input = 60
    else:
        lifetime_m = 0
        latency = lcg.pick(LATENCIES)
        dt_ms = lcg.pick(DT_MS)
        if kind == "serving-batched":
            total = 3 + lcg.below(16)
            batches_n = 2 + lcg.below(3)
            round_index = lcg.pick([-1, 0, 3, 9])
            for size in split_total(total, batches_n):
                arrive.append((round_index, size))
                round_index += lcg.pick(GAPS)
            stop = arrive[-1][0] + lcg.pick([1, 3, 20, 60])
            total_input = 2 if index % 4 == 1 else 0
        elif kind == "serving-idle":
            stop = [-1, 0, 37][index % 3]
        elif kind == "serving-no-sink":
            arrive = [(-1, 2)]
            stop = 3
        else:
            total_input = 2 + lcg.below(39)
    return {
        "index": index,
        "kind": kind,
        "mode": mode,
        "sink": sink,
        "stages": stages,
        "node_cpus": node_cpus,
        "input": total_input,
        "batch": batch,
        "slots": slots,
        "fixed": fixed,
        "cpus10": cpus,
        "window_ms": lcg.pick(WINDOWS_MS),
        "min_points": lcg.pick([1, 5]),
        "interval_ms": lcg.pick(INTERVALS_MS),
        "mult_pct": lcg.pick(MULTIPLIERS_PCT),
        "lower": lcg.pick(LOWER_BOUNDS),
        "steal": steal,
        "poll": lcg.pick(POLLS),
        "lifetime_m": lifetime_m,
        "restart_m": 1,
        "return_last": index % 2,
        "latency": latency,
        "dt_ms": dt_ms,
        "exec_delay": lcg.pick(EXEC_DELAYS),
        "seed": lcg.below(1 << 30),
        "arrive": arrive,
        "stop": stop,
    }


def build_scenarios():
    lcg = Lcg(GENERATOR_SEED)
    scenarios = []
    for kind, number in CATALOGUE:
        for _ in range(number):
            scenarios.append(make_scenario(len(scenarios), kind, lcg))
    return scenarios


def header_line(sc):
    arrive = ",".join("%d:%d" % (arrival_round, items) for arrival_round, items in sc["arrive"]) or "-"
    stop = "-" if sc["stop"] is None else str(sc["stop"])
    return ("scenario %d stages=%d nodes=%s input=%d batch=%s slots=%s fixed=%s cpus10=%s window_ms=%d "
            "min_points=%d interval_ms=%d mult_pct=%d lower=%d steal=%d poll=%d lifetime_m=%d restart_m=%d "
            "return_last=%d latency=%d dt_ms=%d exec_delay=%d seed=%d mode=%s sink=%d arrive=%s stop=%s") % (
        sc["index"], sc["stages"], ",".join(str(c) for c in sc["node_cpus"]), sc["input"],
        ",".join(str(b) for b in sc["batch"]), ",".join(str(s) for s in sc["slots"]),
        ",".join(str(w) for w in sc["fixed"]), ",".join(str(c) for c in sc["cpus10"]), sc["window_ms"],
        sc["min_points"], sc["interval_ms"], sc["mult_pct"], sc["lower"], sc["steal"], sc["poll"],
        sc["lifetime_m"], sc["restart_m"], sc["return_last"], sc["latency"], sc["dt_ms"], sc["exec_delay"],
        sc["seed"], sc["mode"], sc["sink"], arrive, stop)


class _StageBase(specs.Stage):
    """Upstream Stage subclass. The class name becomes the stage name (Stage NN - Cls<i>)."""

    def __init__(self, required, batch):
        self._required = required
        self._batch = batch

    @property
    def required_resources(self):
        return self._required

    @property
    def stage_batch_size(self):
        return self._batch

    def process_data(self, in_data):
        return in_data


def build_pipeline(sc):
    cluster_nodes = {}
    for node_index, cpus in enumerate(sc["node_cpus"]):
        name = "n%d" % node_index
        cluster_nodes[name] = resources.NodeResources(used_cpus=0.0, total_cpus=float(cpus), gpus=[], name=name)
    cluster = resources.ClusterResources(nodes=cluster_nodes)

    config = specs.PipelineConfig(
        execution_mode=specs.ExecutionMode.SERVING if sc["mode"] == "serving" else specs.ExecutionMode.STREAMING,
        enable_work_stealing=bool(sc["steal"]),
        max_tasks_to_poll_per_chunk=sc["poll"],
        return_last_stage_outputs=bool(sc["return_last"]),
        mode_specific=specs.StreamingSpecificSpec(
            autoscale_interval_s=sc["interval_ms"] / 1000.0,
            autoscale_speed_estimation_window_duration_s=sc["window_ms"] / 1000.0,
            autoscale_speed_estimation_min_data_points=sc["min_points"],
            max_queued_multiplier=sc["mult_pct"] / 100.0,
            max_queued_lower_bound=sc["lower"],
        ),
    )
    stage_specs = []
    for idx in range(sc["stages"]):
        cls = type("Cls%d" % idx, (_StageBase,), {})
        required = resources.Resources(cpus=sc["cpus10"][idx] / 10.0, gpus=0.0, is_spmd=False)
        spec = specs.StageSpec(
            stage=cls(required, sc["batch"][idx]),
            num_workers=sc["fixed"][idx],
            slots_per_actor=sc["slots"][idx],
            worker_max_lifetime_m=sc["lifetime_m"],
            worker_restart_interval_m=sc["restart_m"],
            num_setup_attempts_python=1,
            num_run_attempts_python=1,
            ignore_failures=False,
            reset_workers_on_failure=False,
        )
        stage_specs.append(spec.override_with_pipeline_params(config))
    serving_queues = specs.ServingQueues(source=FakeSource(), sink=FakeSink()) if sc["sink"] else None
    pipeline = specs.PipelineSpec(input_data=list(range(1, sc["input"] + 1)), stages=stage_specs, config=config,
                                  serving_queues=serving_queues)
    return pipeline, cluster


def run_scenario(sc, line_hits, arc_hits, code_set):
    STORE.reset(sc["latency"], sc["dt_ms"], sc["exec_delay"])
    SimClock.now = 0.0
    random.seed(sc["seed"])
    ROUND_LINES.clear()
    SERVING.reset(sc)
    SERVING.push_round(-1)
    pipeline, cluster = build_pipeline(sc)

    previous = {"line": None}

    def tracer(frame, event, arg):
        del arg
        if event == "call" and frame.f_code in code_set:
            line_hits.add(frame.f_code.co_firstlineno)
            return local_tracer
        return None

    def local_tracer(frame, event, arg):
        del arg
        if event == "line":
            line_hits.add(frame.f_lineno)
            arc_hits.add((previous["line"], frame.f_lineno))
            previous["line"] = frame.f_lineno
        elif event == "return":
            previous["line"] = None
        return local_tracer

    error = None
    outputs = None
    sys.settrace(tracer)
    try:
        outputs = streaming.run_pipeline(pipeline, cluster)
    except AssertionError:
        # Only the SERVING assert without serving_queues (streaming.py line 699) is expected to raise.
        if not (sc["mode"] == "serving" and not sc["sink"]):
            raise
        error = "assert"
        count("serving_error")
    finally:
        sys.settrace(None)
    hooks = STORE.round
    if error is not None:
        tail = "end hooks=%d error=%s" % (hooks, error)
    else:
        if sc["mode"] == "serving" and not SERVING.stopped:
            raise GeneratorError("scenario %d: the serving loop ended without the stop item" % sc["index"])
        if outputs is None:
            returned = "returned=0 outputs=-"
        else:
            ids = ",".join(str(ref.id) for ref in outputs) if outputs else "-"
            returned = "returned=1 outputs=%s" % ids
        tail = "end hooks=%d %s sunk=%d stopped=%d" % (hooks, returned, SERVING.sunk, int(SERVING.stopped))
    return [header_line(sc)] + ROUND_LINES + [tail]


def install_fakes():
    ray.put = fake_put
    ray.get = fake_get
    ray.wait = fake_wait
    ray.kill = fake_kill
    ray.cancel = fake_cancel
    _scheduling_strategies.NodeAffinitySchedulingStrategy = FakeNodeAffinity
    stage_worker.StageWorker = FakeStageWorker
    actor_pool.Counter = FakeCounter
    actor_pool.time = SimClock
    streaming.time = SimClock
    timing.time = SimClock
    timing.RateLimiter = RoundRateLimiter
    streaming.Gauge = FakeGauge
    streaming.monitoring.PipelineMonitor = FakeMonitor
    streaming.concurrent = SimpleNamespace(futures=SimpleNamespace(ThreadPoolExecutor=FakeJobFuturesExecutor))
    instrument()


def instrument():
    """Wraps upstream methods to count events. Each wrapper calls the original unchanged."""

    original_apply = streaming.Autoscaler.apply_autoscale_result_if_ready

    def apply_wrapper(self, pools):
        pending_before = self._autoscale_future is not None
        original_apply(self, pools)
        if pending_before:
            count("applied" if self._autoscale_future is None else "apply_pending")

    streaming.Autoscaler.apply_autoscale_result_if_ready = apply_wrapper

    original_start = streaming.Autoscaler.start_autoscale_calculation

    def start_wrapper(self, pools, stages_is_dones):
        if self._autoscale_future is not None:
            count("start_skipped_pending")
        original_start(self, pools, stages_is_dones)

    streaming.Autoscaler.start_autoscale_calculation = start_wrapper

    original_steal = actor_pool.ActorPool._attempt_steal_one_task

    def steal_wrapper(self, donor, receiver):
        stolen = original_steal(self, donor, receiver)
        if stolen:
            count("steal_ok")
        return stolen

    actor_pool.ActorPool._attempt_steal_one_task = steal_wrapper

    original_restart = actor_pool.ActorPool._maybe_restart_long_running_actor

    def restart_wrapper(self):
        before = self._last_actor_restart_time
        original_restart(self)
        if self._last_actor_restart_time != before:
            count("restart")

    actor_pool.ActorPool._maybe_restart_long_running_actor = restart_wrapper

    original_stop = actor_pool.ActorPool.stop

    def stop_wrapper(self):
        count("pool_stop")
        original_stop(self)

    actor_pool.ActorPool.stop = stop_wrapper


def run_pipeline_code_objects():
    """The code object of run_pipeline and of the comprehensions nested in it."""
    codes = set()
    pending = [streaming.run_pipeline.__code__]
    while pending:
        code = pending.pop()
        codes.add(code)
        pending.extend(const for const in code.co_consts if hasattr(const, "co_code"))
    return codes


def check_coverage(line_hits, arc_hits, code_set):
    """Every statement of run_pipeline (and its comprehensions) must be reached, except the lines listed below.
    Not reached on purpose: the monitor's log body (687-689, PipelineMonitor is a no-op) and the unreachable elif at
    778. The SERVING branches (697-709, 723-727, 799-801) are reached by the serving scenarios."""
    statement_lines = set()
    for code in code_set:
        statement_lines.update(line for _, line in dis.findlinestarts(code))
    unreached = sorted(statement_lines - line_hits)
    with open(streaming.__file__, encoding="utf-8") as source:
        text = source.read().splitlines()
    unexpected = []
    for line in unreached:
        allowed = (687 <= line <= 689) or line == 778
        if not allowed:
            unexpected.append((line, text[line - 1].strip()))
    print("run_pipeline: %d statement lines, %d reached, not reached: %s"
          % (len(statement_lines), len(statement_lines & line_hits),
             ", ".join(str(line) for line in unreached)), file=sys.stderr)
    print("arcs reached inside run_pipeline: %d" % len(arc_hits - {(None, None)}), file=sys.stderr)
    print("counters: " + ", ".join("%s=%d" % (k, v) for k, v in sorted(COUNTERS.items())), file=sys.stderr)
    if unexpected:
        raise GeneratorError("statements not reached: " + "; ".join("%d %s" % item for item in unexpected))
    missing = [name for name in REQUIRED_COUNTERS if COUNTERS.get(name, 0) == 0]
    if missing:
        raise GeneratorError("fixture did not reach: " + ", ".join(missing))


def main():
    if importlib_version() != EXPECTED_UPSTREAM_VERSION:
        raise GeneratorError("expected cosmos-xenna %s, found %s" % (EXPECTED_UPSTREAM_VERSION,
                                                                    importlib_version()))
    install_fakes()
    code_set = run_pipeline_code_objects()
    line_hits = set()
    arc_hits = set()
    all_lines = []
    scenarios = build_scenarios()
    for sc in scenarios:
        all_lines.extend(run_scenario(sc, line_hits, arc_hits, code_set))
    check_coverage(line_hits, arc_hits, code_set)
    print("scenarios: %d" % len(scenarios), file=sys.stderr)
    sys.stdout.write("\n".join(all_lines) + "\n")


def importlib_version():
    import importlib.metadata

    return importlib.metadata.version("cosmos-xenna")


if __name__ == "__main__":
    main()
