#!/usr/bin/env python3
"""Generates tests/fixtures/cosmos_batch_fixture.txt by running the upstream BATCH run_pipeline.

Development-time only. The C++ runtime never runs Python; the committed fixture is replayed stage by stage and round
by round by tests/cosmos_xenna_batch_test.cc. Upstream: cosmos-xenna 0.2.0, batch.run_pipeline and
batch._determine_number_of_workers_and_scale_pool (cosmos_xenna/pipelines/private/batch.py lines 43-166), together
with the ActorPool and the stage/worker code it drives. The batch module itself is the upstream code, unmodified.

Run from the repository root (needs the cosmos_xenna 0.2.0 package and its ray/attrs dependencies):

    python3 tools/fixtures/cosmos_batch/gen_fixture.py > tests/fixtures/cosmos_batch_fixture.txt

Feasibility: no Ray cluster is needed. Only the Ray boundary and the clock are replaced, in-process, as in
tools/fixtures/cosmos_pipeline_loop/gen_fixture.py:

  * ray.put / ray.get / ray.wait / ray.kill / ray.cancel: a fake object store. A reference is created by ray.put, by a
    setup call, or by a process_data call (the dynamic reference, its metadata reference and one reference per output).
    A setup reference is ready one round after it was issued. Actors run their calls in FIFO order, one at a time: a
    call starts at a round boundary when the actor is idle, and it is ready (latency + extra) rounds after it started,
    where latency is the scenario's and extra is the actor's (see Actor). cancel_task removes a call that has not
    started.
  * NodeAffinitySchedulingStrategy accepts any node name (the real one validates a Ray node id).
  * stage_worker.StageWorker is replaced by a fake whose .options(...).remote(...) returns a handle.
  * ray.util.metrics.Counter (no metrics agent) and cosmos_xenna.pipelines.private.monitoring.PipelineMonitor (a
    no-op context manager whose update() returns False). The monitor only logs.
  * time.time() of the actor_pool and timing modules is one simulated clock, SimClock. time.sleep advances it, and so
    does the round boundary (dt_ms per round). Nothing else moves it.
  * The round boundary is the call timing.RateLimiter.sleep() makes at the end of each iteration of the while loop
    (batch.py line 160). The subclass calls the upstream sleep, then reads the loop's locals from the caller's frame,
    records one line, advances the clock by one round, and completes the Ray side of the round.
  * Stage start and stage end are read at the upstream call sites: the scaling call of _determine (line 146) reads the
    stage's inputs from the caller's frame, and ActorPool.stop (line 162) reads the stage's recorded outputs.

Determinism. Batch uses no random numbers. Every container the loop reads is ordered (list, dict insertion order,
deque), and the times are written as integer milliseconds. Two parts of upstream are not deterministic from one
process to the next, and the catalogue is drawn so that they cannot change the transcript:
  * The Rust allocator and autoscaler keep workers and nodes in HashMap. With one node there is nothing to tie-break,
    and every stage has a fixed worker count (num_workers, or num_workers_per_node with one node, which is ceil(x)),
    so the scaling call returns exactly the requested workers.
  * The Python set of actor ids in ActorPool.stop is only logged, and every worker group has one actor.
Regenerating with other PYTHONHASHSEED values gives the same bytes (checked with three seeds).

Transcript (one line per event, in order):

    scenario <index> stages=<n> nodecpus=<c> input=<N> batch=<b,...> slots=<s,...> workers=<w|->,...
             pernode10=<x|->,... cpus10=<c,...> return_last=<0|1> latency=<L> dt_ms=<ms> steal=<0|1> poll=<k>
             lifetime_m=<m> restart_m=<m>
                                    the scenario: run_pipeline is called with this spec. The node is "n0". Stage i is
                                    class Cls<i>. cpus10 is the stage's CPU need in tenths; a stage's requested workers
                                    are workers when set, else ceil(pernode10 / 10) (num_workers_per_node times one node).
    stage <i> start groups=<g,...|g,...>
                                    the stage's inputs, after its pool has them and before it is scaled. Each group is
                                    the object ids of its inputs, comma-separated; '-' when there are none.
    r=<round> t=<ms> stage=<i> latest=<ids|ids> out=<n> pools=<p;...>
                                    one line per round of the while loop, written at the end of the round (the point where
                                    the upstream loop calls rate_limiter.sleep()). latest holds the output ids of each
                                    task popped this round, newest task first, tasks separated by '|'; '-' for none. out
                                    is the stage's recorded outputs so far. Each p is
                                    slots:ready:pending:used:taskqueue:completed:completed_total:groups:alloc for one pool
                                    (alloc is the allocator's worker count for the stage).
    stage <i> end out=<ids,...|->
                                    after the stage's pool is stopped: the stage's recorded outputs.
    end hooks=<rounds> returned=<0|1> outputs=<ids,...|->
                                    after run_pipeline returns: the number of rounds, whether it returned the last-stage
                                    outputs, and the ids of the returned references in order.

Coverage: the statements of run_pipeline and _determine_number_of_workers_and_scale_pool (and their comprehensions)
are recorded with sys.settrace, and so are the pool events in REQUIRED_COUNTERS. The run fails (GeneratorError) when a
statement is not reached, or when a counter stays at zero.
"""

import dis
import importlib.metadata
import math
import sys

import ray
import ray.util.scheduling_strategies as _scheduling_strategies

from cosmos_xenna.pipelines.private import batch, monitoring, resources, specs
from cosmos_xenna.ray_utils import actor_pool, stage_worker
from cosmos_xenna.utils import timing

EXPECTED_UPSTREAM_VERSION = "0.2.0"
NUM_SCENARIOS = 60
MAX_ROUNDS = 6000
BATCHES = [1, 2, 3, 4, 5]
WORKERS = [1, 2, 3, 4]
SLOTS = [1, 2, 3]
CPUS_TENTHS = [5, 10, 15, 20]
NODE_CPUS = [4, 6, 8, 12, 16, 24, 32]
PER_NODE_TENTHS = [10, 20, 25, 30]
DT_MS = [4, 50, 250, 500, 1000]
LATENCIES = [1, 2, 3]
POLLS = [8, 2]
GENERATOR_SEED = 20261210

# Counters of the upstream events the scenarios must reach (line-level branches are checked by check_coverage).
REQUIRED_COUNTERS = ["steal_ok", "restart", "pool_stop", "per_node_request", "empty_stage"]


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
    """Stands in for the time module inside actor_pool and timing. Moves only at round boundaries and on sleep."""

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
        # Upstream (actor_pool.py) indexes the in-flight map by this key.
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

    Actors are not all equally fast: each takes extra_latency more rounds per call, where extra_latency is
    (5 * handle) % 9 and handle is the actor's number in creation order. Equal actors finish in lockstep and never
    leave a donor with a queued task while a receiver is idle, so work stealing would never be exercised.
    """

    def __init__(self, worker_id, node, handle_id):
        self.worker_id = worker_id
        self.node = node
        self.handle_id = handle_id
        self.extra_latency = (handle_id * 5) % 9
        self.queue = []
        self.current = None


class Store:
    """The fake Ray side: references, actors and calls."""

    def __init__(self):
        self.next_ref = 1
        self.next_handle = 0
        self.round = 0
        self.latency = 1
        self.dt = 0.0
        self.actors = []
        self.by_handle = {}
        self.calls = {}
        self.setups = {}

    def reset(self, latency, dt_ms):
        self.__init__()
        self.latency = latency
        self.dt = dt_ms / 1000.0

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


STORE = Store()


def fake_put(value):
    del value  # the value itself is not needed: only references flow through the pipeline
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


class RoundRateLimiter(timing.RateLimiter):
    """timing.RateLimiter with the round boundary. sleep() is called once per while iteration (batch.py line 160)."""

    def sleep(self):
        super().sleep()
        round_end(sys._getframe(1).f_locals)  # the caller is run_pipeline


def fmt_ms(seconds):
    return int(math.floor(seconds * 1000.0 + 0.5))


def fmt_ids(refs):
    return ",".join(str(ref.id) for ref in refs) if refs else "-"


def fmt_groups(tasks):
    """Each task's refs, tasks separated by '|' and refs by ','; '-' for no tasks."""
    return "|".join(fmt_ids(task.task_data) for task in tasks) if tasks else "-"


def format_round(frame):
    pools = frame["pools"]
    allocator = frame["worker_allocator"]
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
    return "r=%d t=%d stage=%d latest=%s out=%d pools=%s" % (
        STORE.round, fmt_ms(SimClock.now), frame["idx"], fmt_groups(frame["latest_outputs"]),
        len(frame["outputs"]), ";".join(pool_fields))


LINES = []


def round_end(frame):
    if STORE.round >= MAX_ROUNDS:
        raise GeneratorError("the loop did not finish within %d rounds" % MAX_ROUNDS)
    LINES.append(format_round(frame))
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
        steal = index % 2
        restart_case = index % 10 == 9
        if index == 0:
            total_input = 0  # every stage is empty: no rounds, no outputs
        elif index == 1:
            total_input = 1
        elif restart_case:
            total_input = 60
        else:
            total_input = 2 + lcg.below(39)
        batch = [lcg.pick(BATCHES) for _ in range(stages)]
        slots = [lcg.pick([2, 3]) if steal else lcg.pick(SLOTS) for _ in range(stages)]
        workers = []
        per_node = []
        for _ in range(stages):
            # One stage in four asks for num_workers_per_node instead of num_workers (one node: ceil of the value).
            if not restart_case and lcg.below(4) == 0:
                workers.append(None)
                per_node.append(lcg.pick(PER_NODE_TENTHS))
            else:
                # Work stealing needs an idle actor and a donor with queued work, so it uses several actors.
                workers.append(1 if restart_case else (lcg.pick([2, 3, 4]) if steal else lcg.pick(WORKERS)))
                per_node.append(None)
        cpus = [lcg.pick(CPUS_TENTHS) for _ in range(stages)]
        requested = [w if w is not None else int(math.ceil(p / 10.0)) for w, p in zip(workers, per_node)]
        # Stages run one after another and each releases its workers, so the node needs room for the largest stage.
        needed = max(int(math.ceil(r * c / 10.0)) for r, c in zip(requested, cpus))
        node_cpus = max(lcg.pick(NODE_CPUS), needed)
        scenarios.append({
            "index": index,
            "stages": stages,
            "node_cpus": node_cpus,
            "input": total_input,
            "batch": batch,
            "slots": slots,
            "workers": workers,
            "per_node": per_node,
            "cpus10": cpus,
            "return_last": 0 if index % 4 == 3 else 1,
            "latency": 3 if restart_case else lcg.pick(LATENCIES),
            "dt_ms": 1000 if restart_case else lcg.pick(DT_MS),
            "steal": steal,
            "poll": lcg.pick(POLLS),
            "lifetime_m": 1 if restart_case else 0,
            "restart_m": 1,
        })
    return scenarios


def header_line(sc):
    return ("scenario %d stages=%d nodecpus=%d input=%d batch=%s slots=%s workers=%s pernode10=%s cpus10=%s "
            "return_last=%d latency=%d dt_ms=%d steal=%d poll=%d lifetime_m=%d restart_m=%d") % (
        sc["index"], sc["stages"], sc["node_cpus"], sc["input"],
        ",".join(str(b) for b in sc["batch"]), ",".join(str(s) for s in sc["slots"]),
        ",".join("-" if w is None else str(w) for w in sc["workers"]),
        ",".join("-" if p is None else str(p) for p in sc["per_node"]),
        ",".join(str(c) for c in sc["cpus10"]), sc["return_last"], sc["latency"], sc["dt_ms"], sc["steal"],
        sc["poll"], sc["lifetime_m"], sc["restart_m"])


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
    cluster_nodes = {"n0": resources.NodeResources(used_cpus=0.0, total_cpus=float(sc["node_cpus"]), gpus=[],
                                                   name="n0")}
    cluster = resources.ClusterResources(nodes=cluster_nodes)

    # BATCH: no StreamingSpecificSpec (mode_specific stays None, as pipelines.py leaves it for BATCH).
    config = specs.PipelineConfig(
        execution_mode=specs.ExecutionMode.BATCH,
        enable_work_stealing=bool(sc["steal"]),
        max_tasks_to_poll_per_chunk=sc["poll"],
        return_last_stage_outputs=bool(sc["return_last"]),
    )
    stage_specs = []
    for idx in range(sc["stages"]):
        cls = type("Cls%d" % idx, (_StageBase,), {})
        required = resources.Resources(cpus=sc["cpus10"][idx] / 10.0, gpus=0.0, is_spmd=False)
        if sc["workers"][idx] is None:
            num_workers = None
            num_workers_per_node = sc["per_node"][idx] / 10.0
        else:
            num_workers = sc["workers"][idx]
            num_workers_per_node = None
        spec = specs.StageSpec(
            stage=cls(required, sc["batch"][idx]),
            num_workers=num_workers,
            num_workers_per_node=num_workers_per_node,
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
    STORE.reset(sc["latency"], sc["dt_ms"])
    SimClock.now = 0.0
    LINES.clear()
    pipeline, cluster = build_pipeline(sc)
    LINES.append(header_line(sc))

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
        outputs = batch.run_pipeline(pipeline, cluster)
    finally:
        sys.settrace(None)
    if outputs is None:
        returned = "returned=0 outputs=-"
    else:
        ids = ",".join(str(ref.id) for ref in outputs) if outputs else "-"
        returned = "returned=1 outputs=%s" % ids
    return list(LINES) + ["end hooks=%d %s" % (STORE.round, returned)]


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
    timing.time = SimClock
    timing.RateLimiter = RoundRateLimiter
    monitoring.PipelineMonitor = FakeMonitor
    instrument(counters)


def instrument(counters):
    """Wraps upstream methods and functions to record events. Each wrapper calls the original unchanged."""

    def count(name):
        counters[name] = counters.get(name, 0) + 1

    original_determine = batch._determine_number_of_workers_and_scale_pool

    def determine_wrapper(stage_spec, pool, cluster_resources, worker_id_factory):
        frame = sys._getframe(1)  # run_pipeline
        idx = frame.f_locals["idx"]
        if not frame.f_locals["inputs"]:
            count("empty_stage")
        if stage_spec.num_workers_per_node is not None:
            count("per_node_request")
        LINES.append("stage %d start groups=%s" % (idx, fmt_groups(frame.f_locals["inputs"])))
        original_determine(stage_spec, pool, cluster_resources, worker_id_factory)

    batch._determine_number_of_workers_and_scale_pool = determine_wrapper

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
        frame = sys._getframe(1)  # run_pipeline, at pool.stop()
        LINES.append("stage %d end out=%s" % (frame.f_locals["idx"], fmt_ids(frame.f_locals["outputs"])))
        original_stop(self)

    actor_pool.ActorPool.stop = stop_wrapper


def run_pipeline_code_objects():
    """The code objects of run_pipeline, of _determine_number_of_workers_and_scale_pool and of their comprehensions."""
    codes = set()
    pending = [batch.run_pipeline.__code__, batch._determine_number_of_workers_and_scale_pool.__code__]
    while pending:
        code = pending.pop()
        codes.add(code)
        pending.extend(const for const in code.co_consts if hasattr(const, "co_code"))
    return codes


def check_coverage(line_hits, code_set, counters):
    """Every statement of run_pipeline and _determine_number_of_workers_and_scale_pool (and their comprehensions) must
    be reached. A statement reached only by a SERVING pipeline, or by the monitor's logging, would be listed here; the
    batch port has none of those, so nothing is allowed to be missing."""
    statement_lines = set()
    for code in code_set:
        statement_lines.update(line for _, line in dis.findlinestarts(code))
    unreached = sorted(statement_lines - line_hits)
    print("batch: %d statement lines, %d reached, not reached: %s"
          % (len(statement_lines), len(statement_lines & line_hits),
             ", ".join(str(line) for line in unreached) or "none"), file=sys.stderr)
    print("counters: " + ", ".join("%s=%d" % (k, v) for k, v in sorted(counters.items())), file=sys.stderr)
    if unreached:
        raise GeneratorError("statements not reached: " + ", ".join(str(line) for line in unreached))
    missing = [name for name in REQUIRED_COUNTERS if counters.get(name, 0) == 0]
    if missing:
        raise GeneratorError("fixture did not reach: " + ", ".join(missing))


def main():
    if importlib.metadata.version("cosmos-xenna") != EXPECTED_UPSTREAM_VERSION:
        raise GeneratorError("expected cosmos-xenna %s, found %s" % (EXPECTED_UPSTREAM_VERSION,
                                                                    importlib.metadata.version("cosmos-xenna")))
    counters = {}
    install_fakes(counters)
    code_set = run_pipeline_code_objects()
    line_hits = set()
    arc_hits = set()
    all_lines = []
    scenarios = build_scenarios()
    for sc in scenarios:
        all_lines.extend(run_scenario(sc, line_hits, arc_hits, code_set))
    check_coverage(line_hits, code_set, counters)
    print("scenarios: %d" % len(scenarios), file=sys.stderr)
    sys.stdout.write("\n".join(all_lines) + "\n")


if __name__ == "__main__":
    main()
