#!/usr/bin/env python3
"""Generates tests/fixtures/cosmos_actor_pool_fixture.txt by running the upstream ActorPool.

Development-time only. The C++ runtime never runs Python; the committed fixture is replayed by
tests/cosmos_xenna_actor_pool_test.cc. Upstream: cosmos-xenna 0.2.0, class ActorPool in
cosmos_xenna/ray_utils/actor_pool.py (scheduling and actor-state logic only).

Run from the repository root (needs the cosmos_xenna 0.2.0 package and its ray/attrs dependencies):

    python3 tools/fixtures/cosmos_actor_pool/gen_fixture.py > tests/fixtures/cosmos_actor_pool_fixture.txt

Feasibility: no Ray cluster is needed, and the upstream code is not copied or re-implemented. The
pool's own methods (add_actor_to_create, update, _adjust_actors, _add_worker_group,
_create_actor_for_worker_group, _move_pending_actors_to_ready, _check_pending_node_setup_actors,
_try_delete_*, _maybe_restart_long_running_actor, _process_completed_tasks, _schedule_new_tasks,
_work_steal, add_task, set_num_slots_per_actor, maybe_increase_slots_per_actor, _delete_worker_group, ...)
all run unmodified. Only the Ray boundary is replaced, in-process:

  * ray.get / ray.wait / ray.kill / ray.cancel on the ray module, with a fake object store whose
    references complete when a driver operation marks them done (or fail, with an injected error);
  * a NodeAffinitySchedulingStrategy that accepts any node name (the real one validates the Ray node
    id as 56 hex digits);
  * stage_worker.StageWorker, replaced by a fake actor handle that records setup_on_node, setup,
    process_data and cancel_task calls, so the actor creation path (_create_actor_for_worker_group)
    runs without ray.remote;
  * ray.util.metrics.Counter (no metrics agent);
  * actor_pool.time, a driver-controlled clock (time.time() inside the pool's module), so that
    "last became idle", the work-steal threshold and the lifetime restarts are reproducible;
  * the worker allocator (add_worker / remove_worker) and the cluster port registry;
  * a WorkerGroup stand-in holding id and allocations (upstream only reads these two attributes in
    non-SPMD mode; the installed cosmos-xenna binary does not expose the Rust WorkerGroup
    constructor to Python);
  * a stage.Params whose shape reports is_spmd() == False. SPMD pools are out of scope.

Determinism: every scenario uses its own random.Random (a fixed seed, derived from GENERATOR_SEED),
never the module-level random, and the clock only moves on `tick` operations. All pool containers
are ordered (dict insertion order, OrderedDict, list, deque), and every set that is printed is sorted.
Every worker group in this fixture has exactly one actor, so the set iteration in
_process_completed_tasks / _try_delete_* cannot change any visible order. The kill set of
_process_completed_tasks holds at most one group: a restart request is only issued while no other finished
slot is waiting to be processed (see _op_complete). The fixture is therefore independent of PYTHONHASHSEED
(checked with several seeds), and the acceptance check regenerates it and compares.
Ray's own ready order for ray.wait is not defined; the fake store returns ready references in input
order, so the C++ replay follows that order.

Operation grammar (one fixture line per operation, `<op> => <result> | <state>`):

    new <slots> <batch> <steal> <poll> <threshold> <lifetime> <interval> <pct>
                                                    new ActorPool, clock reset to 0. lifetime and
                                                    interval are worker_max_lifetime_m and
                                                    worker_restart_interval_m (minutes); pct is
                                                    max_setup_failure_percentage or '-' for None
    tick <step>                                     clock += step (seconds)
    add <task_id> <origin|->                        add_task(Task([t<task_id>], origin))
    slots <target>                                  set_num_slots_per_actor(target)
    grow <target>                                   maybe_increase_slots_per_actor(target)
    request <group> <node>                          add_actor_to_create(group with one actor on <node>);
                                                    the pool names the actor when it is created
    create <group> <node>                           request + update: the actor is created and pending
    rmreq <group>                                   add_actor_to_delete(<group>) + update
    setup <worker>                                  the Ray side completes the node setup call of <worker>
                                                    (if it runs one), the pool checks node setups; then
                                                    the actor setup call of <worker> (if pending)
                                                    completes, and the pool moves pending actors
    setupfail <worker> node|setup                   as setup, but the named call fails
    update                                          ActorPool.update()
    resize                                          _maybe_resize_num_slots_per_actor()
    process                                         _process_completed_tasks()
    schedule                                        _schedule_new_tasks()
    steal                                           _work_steal()
    start <worker> <task_id>                        worker starts the oldest queued task (Ray side)
    complete <worker> <task_id> <n> <outputs> <further> <restart> [<num_returns>]
                                                    the process_data call of <task_id> finishes with
                                                    <n> output references <outputs>
    delete <group>                                  _delete_worker_group(<group>)
    drain                                           pops every completed task
    faulty <worker>                                 the next cancel_task call on <worker> raises

<result> is None or the exception class name (RuntimeError, ValueError). <origin> is '-' for None
or a node name. <outputs> is '-' for none or '<i>+<j>' (the output reference ids). <further>/<restart>
are 0/1. Only the num_returns argument can differ from <n>, which is the mismatch case.

<state> is one line with the fields, in order:
    t=<ms> q=[<task ids>] done=[<output ids>@<origin>,...] null=<n> comp=<n> dyn=<n> meta=<n>
    slots=<slots_per_actor> used=<n> empty=<n> ready=<n> running=<n> idle=<n> free=<0|1> work=<0|1>
    pend=<num_pending_actors> actors=<num_actors> tried=<n> failed=<n> nodes=[<node,...>]
    pn=[<node>:<worker>,...] wn=[<node>:<worker>|<worker>,...] pa=[<worker>@<node>,...]
    tc=[<group>,...] td=[<group>,...]
    wg=[<group>:<READY|WAITING>:<actors>,...] r=[<worker>@<node>:<primary>:<slot>/<slot>/...:idle,
    <since ms>|busy,...]
A slot is '-' when empty, else the task's input ids ('t3+t4'); q lists the queued tasks the same way
and done lists the output ids of the completed tasks ('7+8@n2'). An origin of None prints as '-'.
pn is the node-setup actors (one per node), wn the actors waiting for a node's setup, pa the actors
running setup, tc and td the queued creations and deletions (front to back). nodes is sorted.
Idle timestamps are printed in whole milliseconds, so both sides can use integer time.

Branch coverage measured on the upstream code while generating is printed to stderr, and the run fails
(GeneratorError) when a required branch is not reached.
"""

import importlib.metadata
import random
import sys

import ray
import ray.util.scheduling_strategies as _scheduling_strategies

from cosmos_xenna.pipelines.private import resources
from cosmos_xenna.ray_utils import actor_pool, stage, stage_worker

EXPECTED_UPSTREAM_VERSION = "0.2.0"
GENERATOR_SEED = 20261210

# Clock steps for a tick operation, in seconds (all exactly representable in binary).
TICK_STEPS = [0, 0.25, 0.5, 1.0, 2.0, 1.25]
NODES = ["n1", "n2", "n3", "n4"]
MAX_LIVE_GROUPS = 6
MAX_QUEUED_CREATES = 3

OP_WEIGHTS = [("add", 18), ("tick", 12), ("create", 6), ("request", 3), ("setup", 12), ("setupfail", 3),
              ("rmreq", 2), ("update", 14), ("resize", 4), ("process", 8), ("schedule", 6), ("steal", 8),
              ("start", 10), ("complete", 10), ("slots", 3), ("delete", 3)]


class GeneratorError(RuntimeError):
    """A mistake in this generator (not an upstream behaviour)."""


class Ref:
    """ray.ObjectRef stand-in. Holds the value the fake store returns on ray.get."""

    next_id = 0

    def __init__(self, kind, label=None):
        Ref.next_id += 1
        self.id = Ref.next_id
        self.kind = kind
        self.label = kind if label is None else label
        self.done = False
        self.value = None
        self.error = None
        self.bad = False  # a completed task whose num_returns does not match its outputs

    def completed(self):
        # Upstream (line 1288) indexes the in-flight map by this key.
        return self

    def __repr__(self):
        return self.kind


def ref_value(value, label="value"):
    ref = Ref("value", label)
    ref.done = True
    ref.value = value
    return ref


def ref_value_error(error):
    ref = Ref("value")
    ref.done = True
    ref.error = error
    return ref


def complete_ref(ref, failed):
    """The Ray side finishes a setup call: it succeeds, or ray.get raises.

    A call's result is fixed by its first completion (as in Ray), so completing it again changes nothing.
    """
    if ref.done:
        return
    ref.done = True
    if failed:
        ref.error = RuntimeError("injected setup failure")


class FakeActor:
    """stage_worker.StageWorker stand-in. One per worker group actor, created by the pool."""

    def __init__(self, worker_id, handle):
        self.worker_id = worker_id
        self.handle = handle
        self.queue = []  # [{task_id, keys, started, dyn}]
        self.faulty = False
        self.starts = 0
        self.started_ids = []  # (assigned id, id the fixture named)

    def setup_on_node(self):
        return Ref("node_setup")

    def setup(self):
        return Ref("setup")

    def process_data(self, task_data):
        dyn = Ref("dynamic")
        self.queue.append({"task_id": None, "keys": tuple(task_data.data_refs), "started": False,
                           "done": False, "dyn": dyn})
        return dyn

    def cancel_task(self, task_data):
        if self.faulty:
            self.faulty = False
            return ref_value_error(RuntimeError("cancel failed on " + self.worker_id))
        key = tuple(task_data.data_refs)
        for i, entry in enumerate(self.queue):
            if entry["keys"] == key and not entry["started"] and not entry["done"]:
                del self.queue[i]
                return ref_value(True)
        return ref_value(False)

    # Driver side (Ray), not part of the pool.
    def start_oldest(self, task_id):
        # Tasks start in the order the pool queued them, so ids follow that order.
        for entry in self.queue:
            if not entry["started"] and not entry["done"]:
                # Tasks start in queue order; the id is this actor's start count. A fixture prefix
                # that guessed another id still starts the oldest queued task.
                self.starts += 1
                entry["started"] = True
                entry["task_id"] = self.starts
                self.started_ids.append((self.starts, task_id))
                return
        raise GeneratorError("worker %s has no queued task to start" % self.worker_id)

    def finish(self, task_id, output_ids, further, restart, nret):
        entry = None
        for candidate in self.queue:
            if candidate["started"] and candidate["task_id"] == task_id:
                entry = candidate
                break
        if entry is None:
            raise GeneratorError("task %s is not running on %s" % (task_id, self.worker_id))
        out_refs = [ref_value("o" + o, "o" + o) for o in output_ids]
        metadata = stage_worker.TaskResultMetadata(
            timing=stage_worker.TimingInfo(),
            failure_info=stage_worker.FailureInfo(
                should_process_further=bool(further),
                should_restart_worker=bool(restart),
                failures_return_nones=False,
            ),
            task_data_info=stage_worker.TaskDataInfo(serialized_input_size=0),
            num_returns=nret,
        )
        entry["dyn"].done = True
        entry["dyn"].value = [ref_value(metadata)] + out_refs
        entry["dyn"].bad = nret != len(out_refs)
        entry["done"] = True


class FakeMethod:
    def __init__(self, name, actor):
        self.name = name
        self.actor = actor

    def remote(self, *args):
        if self.name == "setup_on_node":
            return self.actor.setup_on_node()
        if self.name == "setup":
            return self.actor.setup()
        if self.name == "process_data":
            return self.actor.process_data(args[0])
        if self.name == "cancel_task":
            return self.actor.cancel_task(args[0])
        raise GeneratorError("unexpected actor method " + self.name)


class FakeHandle:
    """ActorHandle stand-in."""

    def __init__(self, worker_id, registry):
        self.worker_id = worker_id
        self.registry = registry
        # process_data and cancel_task share this instance; the setup calls only mint references.
        self.actor = FakeActor(worker_id, self)
        for name in ("setup_on_node", "setup", "process_data", "cancel_task"):
            setattr(self, name, FakeMethod(name, self.actor))


class FakeOptions:
    def __init__(self, registry):
        self.registry = registry

    def remote(self, stage_interface, params, name, metadata):
        handle = FakeHandle(metadata.worker_id, self.registry)
        self.registry.setdefault(metadata.worker_id, []).append(handle)
        return handle


class FakeStageWorker:
    """stage_worker.StageWorker stand-in: .options(...) is a class attribute upstream."""

    registry = {}

    @classmethod
    def options(cls, **kwargs):
        return FakeOptions(cls.registry)


class FakeWorkerGroup:
    def __init__(self, group_id, allocations):
        self.id = group_id
        self.allocations = allocations


class FakeAllocator:
    def add_worker(self, worker):
        pass

    def remove_worker(self, group_id):
        pass


class FakeShape:
    def is_spmd(self):
        return False


class FakeCounter:
    def __init__(self, *args, **kwargs):
        pass

    def inc(self, *args, **kwargs):
        pass


class FakeTime:
    now = 0.0

    @classmethod
    def time(cls):
        return cls.now


class FakeNodeAffinity:
    def __init__(self, node_id, soft):
        self.node_id = node_id
        self.soft = soft


def install_fakes():
    refs = []

    def fake_get(value):
        if isinstance(value, Ref):
            if value.error is not None:
                error = value.error
                raise error
            if not value.done:
                raise GeneratorError("ray.get on an unfinished reference")
            return value.value
        raise GeneratorError("ray.get on %r" % (value,))

    def fake_wait(inflight, num_returns=None, timeout=None, fetch_local=True):
        ready = [r for r in inflight if isinstance(r, Ref) and r.done]
        pending = [r for r in inflight if not (isinstance(r, Ref) and r.done)]
        refs.extend(ready)
        return ready, pending

    def fake_kill(handle):
        # A deleted actor never finishes its queued tasks: nothing is left to complete them.
        handle.process_data.actor.queue = []

    def fake_cancel(ref):
        pass

    ray.get = fake_get
    ray.wait = fake_wait
    ray.kill = fake_kill
    ray.cancel = fake_cancel
    _scheduling_strategies.NodeAffinitySchedulingStrategy = FakeNodeAffinity
    stage_worker.StageWorker = FakeStageWorker
    actor_pool.Counter = FakeCounter
    actor_pool.time = FakeTime


class Coverage:
    """Counters for the upstream branches the fixture is meant to reach (stderr only)."""

    def __init__(self):
        self.counts = {}

    def add(self, name, value=1):
        self.counts[name] = self.counts.get(name, 0) + value

    def maybe(self, name):
        """Records a branch that a forced operation is meant to reach (counted when it is issued)."""
        self.add(name)

    def report(self):
        # steal_error needs a donor with two used slots, so it is only reached in scenarios with at
        # least two slots per actor; the prefix is omitted where it cannot happen.
        required = ["steal_ok", "steal_refused", "pick_none", "pick_some", "delete_returned_tasks",
                    "restart", "mismatch", "slot_error", "null_task",
                    # pending state machine (upstream lines 563-1231, 1470-1494)
                    "request", "create_queue_multi", "request_delete", "delete_request_applied",
                    "node_setup_designated", "waits_for_node_setup", "setup_issued", "node_setup_ok",
                    "node_waiters_released", "node_setup_failed", "actor_ready", "group_ready",
                    "setup_failed", "setup_failed_tolerated", "setup_failed_significant",
                    "delete_pending", "delete_ready", "delete_node_setup", "delete_node_setup_promote",
                    "delete_waiting", "delete_unknown", "lifetime_restart"]
        if self.counts.get("steal_error_prefix", 0) > 0:
            required.append("steal_error")
        missing = [name for name in required if self.counts.get(name, 0) == 0]
        summary = ", ".join("%s=%d" % (k, v) for k, v in sorted(self.counts.items()))
        print("coverage: " + summary, file=sys.stderr)
        if missing:
            raise GeneratorError("fixture did not reach: " + ", ".join(missing))


def instrument(coverage):
    """Wraps the upstream methods with counters. The wrappers call the originals unchanged."""

    def wrap(name, on_call=None, on_result=None):
        original = getattr(actor_pool.ActorPool, name)

        def wrapper(self, *args):
            if on_call is not None:
                on_call(self, *args)
            result = original(self, *args)
            if on_result is not None:
                on_result(self, result, *args)
            return result

        setattr(actor_pool.ActorPool, name, wrapper)

    original_steal = actor_pool.ActorPool._attempt_steal_one_task

    def steal(self, donor, receiver):
        try:
            stolen = original_steal(self, donor, receiver)
        except Exception:
            coverage.add("steal_error")
            raise
        coverage.add("steal_ok" if stolen else "steal_refused")
        return stolen

    actor_pool.ActorPool._attempt_steal_one_task = steal

    original_pick = actor_pool.ActorPool._pick_worker_group_for_task

    def pick(self, task):
        result = original_pick(self, task)
        coverage.add("pick_some" if result is not None else "pick_none")
        return result

    actor_pool.ActorPool._pick_worker_group_for_task = pick

    original_delete = actor_pool.ActorPool._delete_worker_group

    def delete(self, group_id):
        before = sum(a.num_used_slots for a in self._ready_actors.values()
                     if a.metadata.worker_group_id == group_id)
        result = original_delete(self, group_id)
        coverage.add("delete_returned_tasks", before)
        return result

    actor_pool.ActorPool._delete_worker_group = delete

    original_completed = actor_pool.ActorPool._process_completed_task

    def completed(self, actor, slot_num, is_primary):
        restart = original_completed(self, actor, slot_num, is_primary)
        if restart:
            coverage.add("restart")
        return restart

    actor_pool.ActorPool._process_completed_task = completed

    # ---- pending state machine ----
    wrap("add_actor_to_create", on_call=lambda self, group: coverage.add("request"))
    wrap("add_actor_to_delete", on_call=lambda self, group: coverage.add("request_delete"))
    wrap("_add_node_setup_actor", on_call=lambda self, actor, metadata: coverage.add("node_setup_designated"))
    wrap("_add_actor_to_waiting_list", on_call=lambda self, actor, metadata: coverage.add("waits_for_node_setup"))
    wrap("_add_pending_actor", on_call=lambda self, actor, metadata: coverage.add("setup_issued"))

    def on_adjust(self):
        if len(self._worker_groups_to_create) > 1:
            coverage.add("create_queue_multi")
        if len(self._worker_groups_to_delete) > 0:
            coverage.add("delete_request_applied")

    wrap("_adjust_actors", on_call=on_adjust)

    def on_group_ready(self, worker_group_id):
        group = self._worker_groups[worker_group_id]
        if group.state == actor_pool._WorkerGroupState.READY:
            coverage.add("group_ready")

    wrap("_move_worker_group_to_ready_if_all_actors_ready", on_call=lambda self, gid: None,
         on_result=lambda self, result, gid: on_group_ready(self, gid))

    original_node_move = actor_pool.ActorPool._move_pending_node_actor_to_pending

    def node_move(self, node_id):
        waiters = len(self._actors_waiting_for_node_setup.get(node_id, []))
        try:
            original_node_move(self, node_id)
        except Exception:
            coverage.add("node_setup_failed")
            raise
        coverage.add("node_setup_ok")
        if waiters:
            coverage.add("node_waiters_released")

    actor_pool.ActorPool._move_pending_node_actor_to_pending = node_move

    original_actor_move = actor_pool.ActorPool._move_pending_actor_to_ready_or_handle_failure

    def actor_move(self, actor_id):
        failed_before = self._num_actors_failed_to_start
        try:
            original_actor_move(self, actor_id)
        except Exception as exc:
            if self._num_actors_failed_to_start > failed_before:
                coverage.add("setup_failed_significant" if "significantly" in str(exc) else "setup_failed")
            raise
        if self._num_actors_failed_to_start > failed_before:
            coverage.add("setup_failed_tolerated")
        else:
            coverage.add("actor_ready")

    actor_pool.ActorPool._move_pending_actor_to_ready_or_handle_failure = actor_move

    original_try_pending = actor_pool.ActorPool._try_delete_pending_actor

    def try_pending(self, actor_id):
        deleted = original_try_pending(self, actor_id)
        if deleted:
            coverage.add("delete_pending")
        return deleted

    actor_pool.ActorPool._try_delete_pending_actor = try_pending

    original_try_ready = actor_pool.ActorPool._try_delete_ready_actor

    def try_ready(self, actor_id):
        deleted = original_try_ready(self, actor_id)
        if deleted:
            coverage.add("delete_ready")
        return deleted

    actor_pool.ActorPool._try_delete_ready_actor = try_ready

    original_try_node = actor_pool.ActorPool._try_delete_node_setup_actor

    def try_node(self, actor_id):
        node = [n for n, a in self._pending_node_actors.items() if a.metadata.worker_id == actor_id]
        waiting = len(self._actors_waiting_for_node_setup.get(node[0], [])) if node else 0
        deleted = original_try_node(self, actor_id)
        if deleted:
            coverage.add("delete_node_setup")
            if waiting:
                coverage.add("delete_node_setup_promote")
        return deleted

    actor_pool.ActorPool._try_delete_node_setup_actor = try_node

    original_try_waiting = actor_pool.ActorPool._try_delete_waiting_for_node_setup_actor

    def try_waiting(self, actor_id):
        deleted = original_try_waiting(self, actor_id)
        if deleted:
            coverage.add("delete_waiting")
        return deleted

    actor_pool.ActorPool._try_delete_waiting_for_node_setup_actor = try_waiting

    original_delete_actor = actor_pool.ActorPool._delete_actor

    def delete_actor(self, actor_id):
        known = (actor_id in self._pending_actors or actor_id in self._ready_actors or
                 any(a.metadata.worker_id == actor_id for a in self._pending_node_actors.values()) or
                 any(a.metadata.worker_id == actor_id for waiting in self._actors_waiting_for_node_setup.values()
                     for a in waiting))
        if not known:
            coverage.add("delete_unknown")
        return original_delete_actor(self, actor_id)

    actor_pool.ActorPool._delete_actor = delete_actor

    original_restart = actor_pool.ActorPool._maybe_restart_long_running_actor

    def restart(self):
        before = self._last_actor_restart_time
        result = original_restart(self)
        if self._last_actor_restart_time != before:
            coverage.add("lifetime_restart")
        return result

    actor_pool.ActorPool._maybe_restart_long_running_actor = restart


def parse_refs(token):
    if token == "-":
        return []
    return token.split("+")


def format_keys(keys):
    return "+".join(k if isinstance(k, str) else k.label for k in keys)


def state_line(pool):
    queued = "|".join(format_keys(t.task_data) for t in pool._task_queue)
    # A completed task holds the output references; they print like the input references.
    done = ",".join(format_keys(task.task_data) + "@" + (task.origin_node_id or "-")
                    for task in pool.completed_tasks)
    groups = ",".join("%s:%s:%s" % (g.id_, "READY" if g.state == actor_pool._WorkerGroupState.READY else "WAITING",
                                    "|".join(sorted(g.actors)))
                      for g in pool._worker_groups.values())
    actors = []
    for actor in pool._ready_actors.values():
        slot_text = "/".join(format_keys(x.get_task.task.task_data) if x.has_task else "-"
                             for x in actor.slots)
        idle = ("idle,%d" % int(round(actor.last_became_idle_time * 1000))
                if actor.last_became_idle_time is not None else "busy")
        actors.append("%s@%s:%s:%s:%s" % (actor.metadata.worker_id, actor.metadata.allocation.node,
                                          "1" if actor_is_primary(actor) else "0", slot_text, idle))
    meta = len(pool.task_extra_data)
    nodes = ",".join(sorted(pool._nodes_with_completed_setups))
    pending_nodes = ",".join("%s:%s" % (node, a.metadata.worker_id) for node, a in pool._pending_node_actors.items())
    waiting = ",".join("%s:%s" % (node, "|".join(a.metadata.worker_id for a in lst))
                       for node, lst in pool._actors_waiting_for_node_setup.items())
    pending_actors = ",".join("%s@%s" % (a.metadata.worker_id, a.metadata.allocation.node)
                              for a in pool._pending_actors.values())
    to_create = ",".join(g.id for g in pool._worker_groups_to_create)
    to_delete = ",".join(g.id for g in pool._worker_groups_to_delete)
    return ("t=%d q=[%s] done=[%s] null=%d comp=%d dyn=%d meta=%d slots=%d used=%d empty=%d "
            "ready=%d running=%d idle=%d free=%d work=%d pend=%d actors=%d tried=%d failed=%d nodes=[%s] "
            "pn=[%s] wn=[%s] pa=[%s] tc=[%s] td=[%s] wg=[%s] r=[%s]") % (
        int(round(FakeTime.now * 1000)), queued, done, pool_num(pool, "null"), pool_num(pool, "comp"),
        pool_num(pool, "dyn"), meta, pool.slots_per_actor, pool.num_used_slots, pool.num_empty_slots,
        pool.num_ready_actors, pool.num_running_actors, pool.num_idle_actors,
        1 if pool.has_free_slots() else 0, 1 if pool.has_work_or_completed else 0,
        pool.num_pending_actors, pool.num_actors, pool._num_actors_tried_to_start,
        pool._num_actors_failed_to_start, nodes, pending_nodes, waiting, pending_actors,
        to_create, to_delete, groups, ",".join(actors))


def actor_is_primary(actor):
    # Upstream line 1283: rank 0 or None. A non-SPMD actor has rank None.
    return actor.metadata.rank is None or actor.metadata.rank == 0


def pool_num(pool, name):
    # _num_null_tasks, _num_completed_tasks and _num_dynamically_spawned_tasks have no accessor.
    return {"null": pool._num_null_tasks, "comp": pool._num_completed_tasks,
            "dyn": pool._num_dynamically_spawned_tasks}[name]


class Driver:
    def __init__(self, coverage):
        self.coverage = coverage
        self.pool = None
        self.task_id = 0
        self.output_id = 0
        self.next_group = 1

    def execute(self, op):
        try:
            return self._execute(op)
        except GeneratorError:
            raise
        except Exception as exc:  # an upstream exception is part of the observation
            if isinstance(exc, ValueError):
                self.coverage.add("mismatch")
                return "ValueError"
            if isinstance(exc, RuntimeError):
                if "slots per actor" in str(exc):
                    self.coverage.add("slot_error")
                elif "cancel" not in str(exc):  # the steal failure is counted by its wrapper
                    self.coverage.add("runtime_error")
                return "RuntimeError"
            raise GeneratorError("%s raised %r" % (op, exc)) from exc

    def _execute(self, op):
        tokens = op.split(" ")
        name = tokens[0]
        if name == "new":
            slots, batch, steal, poll = int(tokens[1]), int(tokens[2]), int(tokens[3]), int(tokens[4])
            threshold = float(tokens[5])
            lifetime, interval = int(tokens[6]), int(tokens[7])
            pct = None if tokens[8] == "-" else float(tokens[8])
            params = stage.Params(shape=FakeShape(), slots_per_actor=slots, stage_batch_size=batch,
                                  name="pool", worker_max_lifetime_m=lifetime,
                                  worker_restart_interval_m=interval, max_setup_failure_percentage=pct)
            pool_params = actor_pool.PoolParams(enable_work_stealing=bool(steal),
                                                work_steal_idle_threshold_s=threshold,
                                                max_tasks_to_poll_per_chunk=poll)
            # The pool reads the clock when it is built (_last_actor_restart_time, line 497): reset it first.
            FakeTime.now = 0.0
            self.pool = actor_pool.ActorPool(FakeAllocator(), actor_pool.ClusterPortRegistry(), None,
                                            params, "pool", None, pool_params)
            FakeStageWorker.registry = {}
            self.task_id = 0
            self.output_id = 0
            return "None"
        if self.pool is None:
            raise GeneratorError("operation before new: " + op)
        if name == "tick":
            FakeTime.now += float(tokens[1])
            return "None"
        if name == "add":
            self.task_id = max(self.task_id, int(tokens[1]))
            origin = None if tokens[2] == "-" else tokens[2]
            self.pool.add_task(actor_pool.Task([Ref("input", "t" + tokens[1])], origin))
            return "None"
        if name == "slots":
            if int(tokens[1]) < self.pool.slots_per_actor:
                self.coverage.maybe("slot_error")
            self.pool.set_num_slots_per_actor(int(tokens[1]))
            return "None"
        if name == "grow":
            self.pool.maybe_increase_slots_per_actor(int(tokens[1]))
            return "None"
        if name in ("create", "request"):
            group_id, node = tokens[1], tokens[2]
            group = FakeWorkerGroup(group_id, [resources.WorkerResourcesInternal(node, 1.0, [])])
            self.pool.add_actor_to_create(group)
            if name == "create":
                self.pool.update()
            return "None"
        if name == "rmreq":
            self.pool.add_actor_to_delete(FakeWorkerGroup(tokens[1], []))
            self.pool.update()
            return "None"
        if name == "setup":
            self._finish_setup(tokens[1])
            return "None"
        if name == "setupfail":
            if tokens[2] not in ("node", "setup"):
                raise GeneratorError("setupfail takes node or setup: " + op)
            self._finish_setup(tokens[1], node_fails=tokens[2] == "node", setup_fails=tokens[2] == "setup")
            return "None"
        if name == "update":
            self.pool.update()
            return "None"
        if name == "resize":
            self.pool._maybe_resize_num_slots_per_actor()
            return "None"
        if name == "process":
            self.pool._process_completed_tasks()
            self.coverage.add("null_task", self.pool._num_null_tasks > 0)
            return "None"
        if name == "schedule":
            self.pool._schedule_new_tasks()
            return "None"
        if name == "steal":
            self.pool._work_steal()
            return "None"
        if name == "start":
            self._actor(tokens[1]).start_oldest(int(tokens[2]))
            return "None"
        if name == "complete":
            worker_id, task_id, n, outputs = tokens[1], int(tokens[2]), int(tokens[3]), tokens[4]
            further, restart = tokens[5] == "1", tokens[6] == "1"
            if len(tokens) > 7 and int(tokens[7]) != n:
                self.coverage.maybe("mismatch")
            if not further:
                self.coverage.maybe("null_task")
            num_returns = int(tokens[7]) if len(tokens) > 7 else n
            output_ids = parse_refs(outputs)
            if len(output_ids) != n:
                raise GeneratorError("complete: n does not match the outputs")
            self._actor(worker_id).finish(task_id, output_ids, further, restart, num_returns)
            return "None"
        if name == "delete":
            self.pool._delete_worker_group(tokens[1])
            return "None"
        if name == "drain":
            while self.pool.completed_tasks:
                self.pool.completed_tasks.popleft()
            return "None"
        if name == "faulty":
            self._actor(tokens[1]).faulty = True
            self.coverage.maybe("steal_error")
            return "None"
        raise GeneratorError("unknown op: " + op)

    def _finish_setup(self, worker_id, node_fails=False, setup_fails=False):
        """The Ray side completes the node setup call (if this actor runs it), then the actor setup call."""
        pending_node = [node for node, actor in self.pool._pending_node_actors.items()
                        if actor.metadata.worker_id == worker_id]
        if pending_node:
            complete_ref(self.pool._pending_node_actors[pending_node[0]].node_setup_call_ref, node_fails)
            self.pool._check_pending_node_setup_actors()
        if worker_id in self.pool._pending_actors:
            complete_ref(self.pool._pending_actors[worker_id].setup_call_ref, setup_fails)
            self.pool._move_pending_actors_to_ready()

    def _actor(self, worker_id):
        handles = FakeStageWorker.registry.get(worker_id, [])
        if not handles:
            raise GeneratorError("no actor named " + worker_id)
        return handles[-1].actor

    # ---- state inspection used by the chooser ----

    def unfinished_slots(self):
        out = []
        for actor in self.pool._ready_actors.values():
            for index, slot in enumerate(actor.slots):
                if slot.has_task and slot.get_task.object_ref.done:
                    out.append((actor, slot.get_task.object_ref))
        return out

    def started_entries(self):
        out = []
        for worker_id in sorted(FakeStageWorker.registry):
            for entry in self._actor(worker_id).queue:
                if entry["started"] and not entry["done"]:
                    out.append((worker_id, entry["task_id"]))
        return out

    def queued_entries(self):
        """(worker id, the task id that starting the oldest queued task will assign)."""
        out = []
        for worker_id in sorted(FakeStageWorker.registry):
            for entry in self._actor(worker_id).queue:
                if not entry["started"] and not entry["done"]:
                    out.append((worker_id, self._actor(worker_id).starts + 1))
        return out


def weighted(rng, weights):
    total = sum(w for _, w in weights)
    draw = rng.randrange(total)
    for name, weight in weights:
        if draw < weight:
            return name
        draw -= weight
    raise GeneratorError("weighted choice fell through")


def build_op(driver, rng):
    pool = driver.pool
    unfinished = driver.unfinished_slots()
    bad = [actor for actor, ref in unfinished if ref.bad]
    if bad:
        # A num_returns mismatch leaves a finished, unprocessed slot behind; process would raise on
        # every later call. Drop that group (a Ray-side recovery choice, not a pool rule).
        return "delete " + bad[0].metadata.worker_group_id
    groups = list(pool._worker_groups.values())
    group_ids = [g.id_ for g in groups]
    ready_ids = [g.id_ for g in groups if g.state == actor_pool._WorkerGroupState.READY]
    node_owners = sorted(a.metadata.worker_id for a in pool._pending_node_actors.values())
    pending_workers = sorted(set(pool._pending_actors.keys()) | set(node_owners))
    live = len(groups) + len(pool._worker_groups_to_create)
    started = driver.started_entries()
    queued = driver.queued_entries()

    candidates = {}
    candidates["add"] = "add %d %s" % (driver.task_id + 1, rng.choice(["-", "n1", "n2", "n3"]))
    candidates["tick"] = "tick " + str(rng.choice(TICK_STEPS))
    node = rng.choice(NODES)
    name = "r-%d" % driver.next_group
    if live < MAX_LIVE_GROUPS:
        candidates["create"] = "create %s %s" % (name, node)
        if len(pool._worker_groups_to_create) < MAX_QUEUED_CREATES:
            candidates["request"] = "request %s %s" % (name, node)
    if pending_workers:
        candidates["setup"] = "setup " + rng.choice(pending_workers)
        worker = rng.choice(pending_workers)
        mode = rng.choice(["node", "setup"]) if worker in node_owners else "setup"
        candidates["setupfail"] = "setupfail %s %s" % (worker, mode)
    if ready_ids:
        candidates["rmreq"] = "rmreq " + rng.choice(ready_ids)
    candidates["update"] = "update"
    candidates["resize"] = "resize"
    candidates["process"] = "process"
    candidates["schedule"] = "schedule"
    candidates["steal"] = "steal"
    start = _op_start(rng, queued)
    if start is not None:
        candidates["start"] = start
    complete = _op_complete(driver, rng, started)
    if complete is not None:
        candidates["complete"] = complete
    candidates["slots"] = _op_slots(pool, rng)
    if group_ids:
        candidates["delete"] = "delete " + rng.choice(group_ids)
    weights = [(op, weight) for op, weight in OP_WEIGHTS if op in candidates]
    op_name = weighted(rng, weights)
    op = candidates[op_name]
    if op.startswith(("create r-", "request r-")):
        driver.next_group += 1
    return op


def _op_start(rng, queued):
    if not queued:
        return None
    worker_id, task_id = rng.choice(queued)
    return "start %s %d" % (worker_id, task_id)


def _op_complete(driver, rng, started):
    if not started:
        return None
    worker_id, _ = rng.choice(started)
    task_id = None
    for candidate_worker, candidate_task in started:
        if candidate_worker == worker_id:
            task_id = candidate_task
            break
    if task_id is None:
        return None
    n = rng.choice([0, 1, 2, 3])
    outputs = "-"
    if n:
        ids = []
        for _ in range(n):
            driver.output_id += 1
            ids.append(str(driver.output_id))
        outputs = "+".join(ids)
    roll = rng.random()
    if roll < 0.06:
        return "complete %s %d %d %s 1 0 %d" % (worker_id, task_id, n, outputs, n + 1)  # mismatch
    if roll < 0.18 and not driver.unfinished_slots():
        return "complete %s %d %d %s 1 1 %d" % (worker_id, task_id, n, outputs, n)  # restart request
    return "complete %s %d %d %s %d 0 %d" % (worker_id, task_id, n, outputs,
                                             1 if rng.random() < 0.85 else 0, n)


def _op_slots(pool, rng):
    if rng.random() < 0.15:
        return "slots %d" % rng.randrange(1, pool.slots_per_actor + 1)  # lower: raises
    if rng.random() < 0.5:
        return "grow %d" % rng.randrange(pool.slots_per_actor, pool.slots_per_actor + 3)
    return "resize"


# Scenarios: the pool parameters, the number of random operations after the prefix, and the prefix.
SCENARIOS = [
    dict(slots=2, batch=1, steal=False, poll=8, threshold=1.0, lifetime=0, pct=None, steps=70, prefix="base"),
    dict(slots=3, batch=2, steal=True, poll=2, threshold=1.0, lifetime=0, pct=None, steps=70, prefix="base"),
    dict(slots=1, batch=1, steal=True, poll=8, threshold=0.5, lifetime=0, pct=None, steps=45, prefix="base"),
    dict(slots=4, batch=2, steal=False, poll=3, threshold=1.0, lifetime=0, pct=None, steps=60, prefix="base"),
    dict(slots=2, batch=3, steal=True, poll=1, threshold=0.25, lifetime=0, pct=None, steps=70, prefix="base"),
    dict(slots=3, batch=1, steal=True, poll=4, threshold=2.0, lifetime=0, pct=None, steps=70, prefix="base"),
    dict(slots=2, batch=2, steal=False, poll=8, threshold=1.0, lifetime=0, pct=None, steps=60, prefix="base"),
    dict(slots=4, batch=1, steal=True, poll=2, threshold=0.75, lifetime=0, pct=None, steps=90, prefix="base"),
    dict(slots=2, batch=1, steal=False, poll=8, threshold=1.0, lifetime=1, pct=None, steps=80,
         prefix="lifecycle"),
    dict(slots=1, batch=2, steal=False, poll=8, threshold=1.0, lifetime=0, pct=50.0, steps=60,
         prefix="percentage"),
    dict(slots=3, batch=1, steal=True, poll=8, threshold=1.0, lifetime=0, pct=None, steps=60,
         prefix="steal_success"),
]


def base_prefix(slots, steal):
    """Forced operations that reach the branches random choice may miss, for the steal and task scenarios.

    The pool starts empty, so the prefix builds the actors and tasks it needs itself. Two forms:
    a num_returns mismatch (ValueError on the next process) and a null task (should_process_further
    False) in every scenario; a lowered slot count and a cancel_task exception on the donor in the
    scenarios that enable work stealing. Every actor is created and then set up, as the pool does.
    """
    # The mismatch leaves a finished, unprocessed slot behind; build_op answers it with a delete of
    # that group, so it comes last and only its own group is affected.
    mismatch = "complete pool-1 1 1 o1 1 0 2"   # num_returns 2, one output reference
    # (only used by the non-steal prefix; the steal prefix uses task 2 for it)
    null = "complete pool-1 1 1 o2 0 0 1"       # should_process_further False
    if slots >= 2:
        prefix = ["create g-1 n1", "setup pool-1", "add 1 -", "add 2 -", "update",
                  "start pool-1 1", "start pool-1 2", null, mismatch]
    else:
        # One slot: the pool schedules a single task, so only the start is possible.
        prefix = ["create g-1 n1", "setup pool-1", "add 1 -", "update", "start pool-1 1"]
    if steal and slots >= 2:
        # Three groups, so one _work_steal call walks every refusal it has: pool-3 is the idle
        # receiver; pool-1 (faulty) and pool-2 are donors. Donor order rotates, so the first call
        # reaches pool-1 (cancel_task raises) and the second reaches pool-2, whose most recently
        # scheduled task has already started (cancel refused, the pump returns False).
        prefix = ["create g-1 n1", "setup pool-1", "add 1 -", "add 2 -", "update",
                  "start pool-1 1", "start pool-1 2",
                  "tick 1.0",
                  "create g-2 n2", "setup pool-2", "add 3 -", "update", "start pool-2 1",
                  "create g-3 n3", "setup pool-3", "tick 2.0", "faulty pool-1",
                  "steal",                       # RuntimeError from the donor's cancel_task
                  "steal",                       # refused: the donor's task already started
                  "slots 1",                     # lower than the scenario's slot count
                  null, "complete pool-1 2 1 o3 1 0 2"]
    return prefix


def lifecycle_prefix():
    """Forced operations for the node-setup and deletion branches, and the lifetime restart.

    Pool numbering: actors are named in creation order (LIFO for a batch of queued creations). The
    comments name the branch each operation reaches.
    """
    return [
        # setup failure without max_setup_failure_percentage: the failing actor's group is deleted, and
        # the failed actor is no longer tracked (delete_unknown).
        "create g-1 n1",                 # pool-1: node setup actor of n1
        "setupfail pool-1 setup",        # node setup succeeds, the actor setup fails -> RuntimeError
        # node setup with waiting actors
        "create g-2 n2",                 # pool-2: node setup actor of n2
        "create g-3 n2",                 # pool-3: waits for n2
        "create g-4 n2",                 # pool-4: waits for n2
        "setup pool-2",                  # node setup done: pool-2, pool-3, pool-4 pending; pool-2 ready
        "setup pool-3",
        "setup pool-4",
        # deleting the node setup actor promotes the first waiting actor
        "create g-5 n3",                 # pool-5: node setup actor of n3
        "create g-6 n3",                 # pool-6: waits for n3
        "delete g-5",                    # promotes pool-6 to node setup (delete_node_setup_promote)
        # node setup failure: the group is deleted, the waiting actor stays waiting
        "setupfail pool-6 node",         # RuntimeError
        "create g-7 n3",                 # pool-7: node setup actor of n3 again
        "create g-8 n3",                 # pool-8: waits for n3
        "delete g-8",                    # delete_waiting
        "setup pool-7",                  # node setup done; pool-7 ready
        # a node whose setup is done goes straight to pending; deleting a pending actor and a ready actor
        "create g-9 n3",                 # pool-9: pending at once
        "delete g-9",                    # delete_pending
        "delete g-7",                    # delete_ready (pool-7 is ready)
        # lifetime restart: the actors ready since time 0 are older than one minute at time 65
        "tick 65.0",
        "update",                        # restart of the longest-running actor (lifetime_restart)
        "setup pool-10",                 # the restarted actor (new id) becomes ready
        # queued creations are applied last queued first; queued deletions too
        "request g-10 n4",
        "request g-11 n4",
        "update",                        # create_queue_multi: g-11 gets pool-11, g-10 gets pool-12
        "setup pool-11",
        "setup pool-12",
        "rmreq g-10",                    # request_delete, delete_request_applied
    ]


def percentage_prefix():
    """max_setup_failure_percentage 50: failures are tolerated until the failure rate is significant.

    With 8 tries of which 7 failed, the binomial test gives p < 0.05 and the rate is above 50%: the
    eighth failure raises (lines 851-860). Earlier failures only delete their group (lines 862-865).
    """
    prefix = ["create g-1 n1", "setup pool-1"]
    for index in range(2, 9):
        prefix.append("create g-%d n1" % index)
        prefix.append("setupfail pool-%d setup" % index)
    return prefix


def steal_success_prefix():
    """Work stealing that succeeds: pool-1 holds three tasks, and idle pool-2 steals the oldest-indexed one.

    All three tasks were scheduled at time 0, so the donor's candidate is its first used slot (line 1341).
    The cancel succeeds (the task has not started), so each steal requeues a task (lines 1361-1372).
    """
    return ["create g-1 n1", "setup pool-1", "add 1 -", "add 2 -", "add 3 -", "update",
            "create g-2 n2", "setup pool-2", "tick 2.0", "steal", "steal"]


def scenario_prefix(spec, index):
    if spec["prefix"] == "lifecycle":
        return lifecycle_prefix()
    if spec["prefix"] == "percentage":
        return percentage_prefix()
    if spec["prefix"] == "steal_success":
        return steal_success_prefix()
    return base_prefix(spec["slots"], spec["steal"])


def main():
    version = importlib.metadata.version("cosmos-xenna")
    if version != EXPECTED_UPSTREAM_VERSION:
        print("expected cosmos-xenna %s, found %s" % (EXPECTED_UPSTREAM_VERSION, version), file=sys.stderr)
        return 2
    install_fakes()
    coverage = Coverage()
    instrument(coverage)
    print("# cosmos-xenna 0.2.0 ActorPool scheduling and actor-state logic, generated by")
    print("# tools/fixtures/cosmos_actor_pool/gen_fixture.py. Replayed by")
    print("# tests/cosmos_xenna_actor_pool_test.cc. One line per operation:")
    print("# <op> => <result> | <state>")
    steps = 0
    for index, spec in enumerate(SCENARIOS):
        rng = random.Random(GENERATOR_SEED + 7919 * index)
        driver = Driver(coverage)
        prefix = scenario_prefix(spec, index)
        print("# scenario %d: slots=%d batch=%d steal=%d poll=%d threshold=%s lifetime=%d pct=%s prefix=%d random=%d" % (
            index, spec["slots"], spec["batch"], int(spec["steal"]), spec["poll"], spec["threshold"],
            spec["lifetime"], spec["pct"], len(prefix), spec["steps"]))
        op = "new %d %d %d %d %s %d 1 %s" % (
            spec["slots"], spec["batch"], int(spec["steal"]), spec["poll"], spec["threshold"], spec["lifetime"],
            "-" if spec["pct"] is None else spec["pct"])
        result = driver.execute(op)
        print("%s => %s | %s" % (op, result, state_line(driver.pool)))
        steps += 1
        for op in prefix:
            result = driver.execute(op)
            print("%s => %s | %s" % (op, result, state_line(driver.pool)))
            steps += 1
        for _ in range(spec["steps"]):
            op = build_op(driver, rng)
            result = driver.execute(op)
            print("%s => %s | %s" % (op, result, state_line(driver.pool)))
            steps += 1
    print("generated %d operations" % steps, file=sys.stderr)
    coverage.report()
    return 0


if __name__ == "__main__":
    sys.exit(main())
