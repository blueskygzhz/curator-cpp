#!/usr/bin/env python3
"""Generates tests/fixtures/cosmos_pipeline_loop_fixture.txt by running the upstream run_pipeline.

Development-time only. The C++ runtime never runs Python; the committed fixture is replayed round by round by
tests/cosmos_xenna_pipeline_loop_test.cc. Upstream: cosmos-xenna 0.2.0, streaming.run_pipeline
(cosmos_xenna/pipelines/private/streaming.py lines 589-832) together with the Queue, the Autoscaler and the
ActorPool it drives. The main loop itself is the upstream code, unmodified.

Run from the repository root (needs the cosmos_xenna 0.2.0 package and its ray/attrs dependencies):

    python3 tools/fixtures/cosmos_pipeline_loop/gen_fixture.py > tests/fixtures/cosmos_pipeline_loop_fixture.txt

Feasibility: no Ray cluster is needed, and the loop itself is not changed. Only the Ray boundary and the clock are
replaced, in-process:

  * ray.put / ray.get / ray.wait / ray.kill / ray.cancel: a fake object store. A reference is created by
    ray.put, by a setup call, or by a process_data call (the dynamic reference, its metadata reference and one
    reference per output). A setup reference is ready one round after it was issued. Actors run their calls in
    FIFO order, one at a time: a call starts at a round boundary when the actor is idle, and it is ready
    (latency + extra) rounds after it started, where latency is the scenario's and extra is the actor's (see
    Actor). cancel_task removes a call that has not started.
  * NodeAffinitySchedulingStrategy accepts any node name (the real one validates a Ray node id).
  * stage_worker.StageWorker is replaced by a fake whose .options(...).remote(...) returns a handle.
  * ray.util.metrics.Gauge / Counter (no metrics agent) and streaming.monitoring.PipelineMonitor (a no-op
    context manager whose update() returns False). The monitor and the loop metrics only log.
  * time.time() of the streaming, actor_pool and timing modules is one simulated clock, SimClock. time.sleep
    advances it, and so does the round boundary (dt_ms per round). Nothing else moves it, so the C++ replay can
    reproduce every read.
  * ThreadPoolExecutor(max_workers=1) is a deferred executor. A submitted autoscale job is due `exec_delay`
    rounds after its submission and runs at the end of the first round at which it is due, so the pending
    calculation is observed both pending and finished.
  * The round boundary is the call timing.RateLimiter.sleep() makes at the end of each iteration of the loop
    (streaming.py line 821). The subclass calls the upstream sleep, then reads the loop's locals from the
    caller's frame, records one line, runs the deferred executor, advances the clock by one round, and
    completes the Ray side of the round.

Determinism. Every scenario seeds the module-level random (random.shuffle in Queue.maybe_get_batch) with its own
seed. Every container the loop reads is ordered (list, dict insertion order, deque), and the times are written as
integer milliseconds. Two parts of upstream are not deterministic from one process to the next, and the catalogue
is drawn so that they cannot change the transcript:
  * The Rust allocator and autoscaler keep workers and nodes in HashMap. When two choices tie (two equal nodes,
    or a float sum taken in a different order), the process hash seed decides which one comes out. So each
    scenario has one node, and every stage has a fixed worker count (num_workers): the autoscaler still runs on its
    rate limit and its results are applied, but the counts it returns are the requested ones.
  * The Python set of actor ids and the other hash-ordered sets are not iterated in a way that changes the order
    here: every worker group has one actor, and no restart kills two groups in one round.
With one node, the actors of a stage are placed on that node, so all tasks have the same origin node. To keep
actors from running in lockstep (which would never leave a donor with a queued task while a receiver is idle),
each actor takes (5 * handle) % 9 extra rounds per call, where handle is its number in creation order.
Regenerating with other PYTHONHASHSEED values gives the same bytes (checked with six seeds).

Operation grammar (the fixture is a list of lines):

    scenario <index> stages=<n> nodes=<cpus,...> input=<N> batch=<b,...> slots=<s,...> fixed=<w|->,...>
             cpus10=<c,...> window_ms=<ms> min_points=<k> interval_ms=<ms> mult_pct=<p> lower=<k> steal=<0|1>
             poll=<k> lifetime_m=<m> restart_m=<m> return_last=<0|1> latency=<L> dt_ms=<ms> exec_delay=<D>
             seed=<S>
                                    the scenario: run_pipeline is called with this spec. nodes are named n0, n1,
                                    ...; stage i is class Cls<i>; cpus10 is the stage's CPU need in tenths; fixed
                                    is num_workers or '-' for the autoscaler's choice.
    r=<round> t=<ms> ap=<0|1> done=<d,...> in=<n> q=<n,...> out=<n> pools=<p;...>
                                    one line per round, written at the end of the round (the point where the
                                    upstream loop calls rate_limiter.sleep()). done holds stage_is_dones; in is
                                    len(input_queue); q holds len of each stage queue; out is len(queues[-1]);
                                    ap is 1 while an autoscale calculation is pending. Each p is
                                    slots:ready:pending:used:taskqueue:completed:completed_total:groups:alloc
                                    for one pool (alloc is the allocator's worker count for the stage).
    end hooks=<rounds> returned=<0|1> outputs=<ids,...|->
                                    after run_pipeline returns: the number of rounds, whether it returned the
                                    last-stage outputs, and the ids of the returned references in order.

Coverage: the statements of run_pipeline (and of its comprehensions) that the scenarios reach are recorded with
sys.settrace, and so are the autoscaler and pool events in REQUIRED_COUNTERS. The run fails (GeneratorError)
when a statement is not reached, except the statements that can only run in SERVING mode, the monitor log body
(PipelineMonitor is a no-op here) and the unreachable elif at line 778, or when a counter stays at zero.
"""

import dis
import math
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
NUM_SCENARIOS = 72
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
DT_MS = [4, 50, 250, 500, 1000]
LATENCIES = [1, 2, 3]
EXEC_DELAYS = [0, 1, 2]

# Counters of the upstream events the scenarios must reach (line-level branches are checked by check_coverage).
REQUIRED_COUNTERS = ["applied", "apply_pending", "start_skipped_pending", "steal_ok", "restart", "pool_stop"]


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

    Actors are not all equally fast: an actor takes extra_latency more rounds per call, where extra_latency is its
    handle number modulo 3. Equal actors finish in lockstep and never leave a donor with a queued task while a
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
    return "r=%d t=%d ap=%d done=%s in=%d q=%s out=%d pools=%s" % (
        round_index, fmt_ms(SimClock.now), pending, dones, len(frame["input_queue"]), queue_fields,
        len(queues[-1]) if queues else 0, ";".join(pool_fields))


ROUND_LINES = []


def round_end(frame):
    if STORE.round >= MAX_ROUNDS:
        raise GeneratorError("the loop did not finish within %d rounds" % MAX_ROUNDS)
    ROUND_LINES.append(format_round(STORE.round, frame))
    STORE.pump()
    SimClock.now += STORE.dt
    STORE.round += 1
    STORE.progress()


# ---------------------------------------------------------------------------
# Scenario catalogue
# ---------------------------------------------------------------------------


def build_scenarios():
    lcg = Lcg(GENERATOR_SEED)
    scenarios = []
    for index in range(NUM_SCENARIOS):
        stages = (1, 2, 3)[index % 3]
        # One node per scenario. Upstream's Rust allocator breaks ties between equal nodes in HashMap order, which
        # differs from one process to the next (the same spec then places a worker on another node). With one node
        # there is nothing to break, so every run gives the same placement and the same transcript.
        node_cpus = [lcg.pick(NODE_CPUS)]
        if index == 0:
            total_input = 0
        elif index == 1:
            total_input = 1
        else:
            total_input = 2 + lcg.below(39)
        batch = [lcg.pick(BATCHES) for _ in range(stages)]
        steal = index % 2
        # Stealing needs an idle actor and a donor with two used slots, so stealing scenarios use several slots and
        # several actors per stage (the catalogue is drawn so that both kinds occur for each stage count).
        slots = [lcg.pick([2, 3]) if steal else lcg.pick(SLOTS) for _ in range(stages)]
        # Every stage has a fixed number of workers. Upstream's autoscaler sums its measurements in Rust HashMap order,
        # so an autoscaled count can differ from one process to the next (a stage got 32 actors in one run and none
        # in another, on the same spec). A fixed count makes the autoscaler's answer the requested one. The
        # autoscaler still runs on the rate limit, and each result is applied as upstream does.
        fixed = []
        for _ in range(stages):
            fixed.append((2 + lcg.below(2)) if steal else (1 + lcg.below(3)))
        cpus = [lcg.pick(CPUS_TENTHS) for _ in range(stages)]
        # _verify_enough_resources: each stage needs cpus * (num_workers or 1) CPUs (tenths here).
        needed_tenths = sum(c * (w if w is not None else 1) for c, w in zip(cpus, fixed))
        spare_tenths = 40 if steal else 0  # room for an autoscaled stage to grow
        while sum(node_cpus) * 10 < needed_tenths + spare_tenths:
            node_cpus[0] += 4
        restart_case = index % 12 == 5
        if restart_case:
            # worker_max_lifetime_m is one minute and a round is one second: the pipeline must run for more than a
            # minute with an actor that is ready, so the restart path (remove + add of the same group) is taken.
            total_input = 60
            batch = [1] * stages
            fixed = [1] * stages
        scenarios.append({
            "index": index,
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
            "lifetime_m": 1 if restart_case else 0,
            "restart_m": 1,
            "return_last": 0 if index % 4 == 3 else 1,
            "latency": 3 if restart_case else lcg.pick(LATENCIES),
            "dt_ms": 1000 if restart_case else (lcg.pick([250, 500, 1000]) if steal else lcg.pick(DT_MS)),
            "exec_delay": lcg.pick(EXEC_DELAYS),
            "seed": lcg.below(1 << 30),
        })
    return scenarios


def header_line(sc):
    return ("scenario %d stages=%d nodes=%s input=%d batch=%s slots=%s fixed=%s cpus10=%s window_ms=%d "
            "min_points=%d interval_ms=%d mult_pct=%d lower=%d steal=%d poll=%d lifetime_m=%d restart_m=%d "
            "return_last=%d latency=%d dt_ms=%d exec_delay=%d seed=%d") % (
        sc["index"], sc["stages"], ",".join(str(c) for c in sc["node_cpus"]), sc["input"],
        ",".join(str(b) for b in sc["batch"]), ",".join(str(s) for s in sc["slots"]),
        ",".join("-" if w is None else str(w) for w in sc["fixed"]),
        ",".join(str(c) for c in sc["cpus10"]), sc["window_ms"], sc["min_points"], sc["interval_ms"],
        sc["mult_pct"], sc["lower"], sc["steal"], sc["poll"], sc["lifetime_m"], sc["restart_m"],
        sc["return_last"], sc["latency"], sc["dt_ms"], sc["exec_delay"], sc["seed"])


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
    pipeline = specs.PipelineSpec(input_data=list(range(1, sc["input"] + 1)), stages=stage_specs, config=config)
    return pipeline, cluster


def run_scenario(sc, line_hits, arc_hits, code_set):
    STORE.reset(sc["latency"], sc["dt_ms"], sc["exec_delay"])
    SimClock.now = 0.0
    random.seed(sc["seed"])
    ROUND_LINES.clear()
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

    sys.settrace(tracer)
    try:
        outputs = streaming.run_pipeline(pipeline, cluster)
    finally:
        sys.settrace(None)
    hooks = STORE.round
    if outputs is None:
        returned = "returned=0 outputs=-"
    else:
        ids = ",".join(str(ref.id) for ref in outputs) if outputs else "-"
        returned = "returned=1 outputs=%s" % ids
    lines = [header_line(sc)] + ROUND_LINES + ["end hooks=%d %s" % (hooks, returned)]
    return lines


def install_fakes(counters):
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
    instrument(counters)


def instrument(counters):
    """Wraps upstream methods to count events. Each wrapper calls the original unchanged."""

    def count(name):
        counters[name] = counters.get(name, 0) + 1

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


def check_coverage(line_hits, arc_hits, code_set, counters):
    """Every statement of run_pipeline (and its comprehensions) must be reached, except the lines listed below.
    A branch that the loop takes is a statement on that branch, so this also checks the branches. Not reached on
    purpose: SERVING (698-709, 723-727, 800-801), the monitor's log body (687-689, PipelineMonitor is a no-op) and the
    unreachable elif at 778."""
    run_code = streaming.run_pipeline.__code__
    statement_lines = set()
    for code in code_set:
        statement_lines.update(line for _, line in dis.findlinestarts(code))
    unreached = sorted(statement_lines - line_hits)
    with open(streaming.__file__, encoding="utf-8") as source:
        text = source.read().splitlines()
    unexpected = []
    for line in unreached:
        allowed = (698 <= line <= 709) or (723 <= line <= 727) or line in (800, 801) or line == 778 \
            or (687 <= line <= 689)
        if not allowed:
            unexpected.append((line, text[line - 1].strip()))
    print("run_pipeline: %d statement lines, %d reached, not reached: %s"
          % (len(statement_lines), len(statement_lines & line_hits),
             ", ".join(str(line) for line in unreached)), file=sys.stderr)
    print("arcs reached inside run_pipeline: %d" % len(arc_hits - {(None, None)}), file=sys.stderr)
    print("counters: " + ", ".join("%s=%d" % (k, v) for k, v in sorted(counters.items())), file=sys.stderr)
    if unexpected:
        raise GeneratorError("statements not reached: " + "; ".join("%d %s" % item for item in unexpected))
    missing = [name for name in REQUIRED_COUNTERS if counters.get(name, 0) == 0]
    if missing:
        raise GeneratorError("fixture did not reach: " + ", ".join(missing))
    del run_code


def main():
    if importlib_version() != EXPECTED_UPSTREAM_VERSION:
        raise GeneratorError("expected cosmos-xenna %s, found %s" % (EXPECTED_UPSTREAM_VERSION,
                                                                    importlib_version()))
    counters = {}
    install_fakes(counters)
    code_set = run_pipeline_code_objects()
    line_hits = set()
    arc_hits = set()
    all_lines = []
    scenarios = build_scenarios()
    for sc in scenarios:
        lines = run_scenario(sc, line_hits, arc_hits, code_set)
        all_lines.extend(lines)
    check_coverage(line_hits, arc_hits, code_set, counters)
    print("scenarios: %d" % len(scenarios), file=sys.stderr)
    sys.stdout.write("\n".join(all_lines) + "\n")


def importlib_version():
    import importlib.metadata

    return importlib.metadata.version("cosmos-xenna")


if __name__ == "__main__":
    main()
