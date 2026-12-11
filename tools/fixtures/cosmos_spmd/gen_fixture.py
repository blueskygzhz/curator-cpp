#!/usr/bin/env python3
"""Generates tests/fixtures/cosmos_spmd_fixture.txt by running the upstream ActorPool in SPMD mode.

Development-time only. The C++ runtime never runs Python; the committed fixture is replayed by
tests/cosmos_xenna_spmd_test.cc. Upstream: cosmos-xenna 0.2.0, class ActorPool in
cosmos_xenna/ray_utils/actor_pool.py, with a stage whose shape is SPMD (stage.Params.shape.is_spmd()).

Run from the repository root (needs the cosmos_xenna 0.2.0 package and its ray/attrs dependencies):

    python3 tools/fixtures/cosmos_spmd/gen_fixture.py > tests/fixtures/cosmos_spmd_fixture.txt

What is upstream, unmodified:
  * ActorPool and every method it calls for SPMD: _add_worker_group (split by GPU, rendezvous, one actor per
    split), _create_actor_for_worker_group (rank, local_rank, world_size, rendezvous, the one-GPU check, the
    env vars, no CUDA_VISIBLE_DEVICES), _find_rendevous_params_for_worker_group, _get_rendevous_params_for_node
    (its retry loop and its error), _delete_worker_group (port release), _process_completed_task (the primary
    rule), _maybe_restart_long_running_actor (disabled for SPMD), the node setup and the setup states.
  * WorkerGroup and its split_allocation_per_gpu() (Rust, from the installed package), WorkerAllocator (Rust),
    WorkerResources.from_internal, WorkerShape (Rust), DistributedExecutionParams.to_env_var_dict(),
    NcclRendevousParams, ClusterPortRegistry and _NodePortRegistry.
  * The worker groups come from the upstream fragmentation autoscaler (run_fragmentation_autoscaler on a
    Problem with an SPMD stage). Each scenario asks for a number of workers; the placement (node and GPU
    indices, one allocation per node) is the autoscaler's.

Stand-ins (the replacements, each with the upstream line it replaces):
  1. portpicker.pick_unused_port (actor_pool.py line 388, inside _get_rendevous_params_for_node): returns
     20000 + 100 * node_number + k, where k is the number of picks made by the current rendezvous call
     (1, 2, ...). node_number is 1 for n1 and 2 for n2. Deterministic; the retry loop of lines 387-389 is upstream and
     runs unchanged, so a port already in use on the node is skipped by the next pick.
  2. ray.util.get_node_ip_address (actor_pool.py line 386): returns 10.0.0.<node_number>. The call starts a new
     rendezvous, so it also resets k.
  These two are the only replacements of upstream logic. Everything else is the Ray boundary, replaced as in
  tools/fixtures/cosmos_actor_pool/gen_fixture.py:
  3. ray.get / ray.wait / ray.kill / ray.cancel: a fake object store; a reference completes when the driver
     completes it (or fails, with an injected error).
  4. NodeAffinitySchedulingStrategy: accepts any node name (the real one validates a 56-hex-digit Ray node id).
  5. stage_worker.StageWorker: a fake actor handle. It records the runtime_env that upstream passes to
     .options(...), so the env vars are the ones upstream built.
  6. _get_rendevous_params_for_node (a @ray.remote function): .options(...).remote(...) runs the function's own
     body in this process on the node named by its scheduling strategy. The body is upstream's.
  7. ray.util.metrics.Counter (no metrics agent), and actor_pool.time (a driver-controlled clock).
  8. The rendezvous call's error: a RuntimeError from the body is returned as a failed reference; Ray would
     wrap it in its task error, which is not part of this fixture.

Determinism: every scenario has its own random.Random (a fixed seed, derived from GENERATOR_SEED), never the
module-level random, and the clock moves only on `tick` operations. Every set that is printed is sorted. The
pool iterates two sets whose order depends on PYTHONHASHSEED: the actors of a worker group (in _delete_worker_group
and _schedule_task_on_worker_group) and the groups that a finished slot kills. The first matters for the order of
requeued tasks only when two ready actors of one group hold different task lists. The driver therefore deletes a
group only when its ready actors hold identical task lists (or no tasks), and it issues no restart request in this
fixture. With that, the fixture is independent of PYTHONHASHSEED (checked with several seeds).

Operation grammar (one fixture line per operation, `<op> => <result> | <state>`):

    new <slots> <batch> <poll> <lifetime> <interval>  the pool, SPMD stage; clock reset to 0. lifetime and
                                                    interval are worker_max_lifetime_m and worker_restart_interval_m
    tick <step>                                     clock += step (seconds)
    add <task_id> <origin|->                        add_task(Task([t<task_id>], origin))
    slots <target> / grow <target>                  set_num_slots_per_actor / maybe_increase_slots_per_actor
    create <group> <placement>                      add_actor_to_create(group) + update: the group's actors are created
    request <group> <placement>                     add_actor_to_create(group)
    rmreq <group>                                   add_actor_to_delete(group) + update
    delete <group>                                  _delete_worker_group(group)
    setup <worker>                                  the Ray side completes the node setup call of <worker> (if it runs
                                                    one), the pool checks node setups; then the actor setup call of
                                                    <worker> (if pending) completes, and the pool moves pending actors
    setupfail <worker> node|setup                   as setup, but the named call fails
    update / resize / process / schedule            ActorPool.update() / _maybe_resize_num_slots_per_actor() /
                                                    _process_completed_tasks() / _schedule_new_tasks()
    start <worker> <task_id>                        the worker starts its oldest queued task (Ray side)
    complete <worker> <task_id> <n> <outputs> <further>
                                                    the process_data call of <task_id> finishes with <n> output
                                                    references <outputs>; num_returns is <n>
    drain                                           pops every completed task
    mismatch <placement>                            _create_actor_for_worker_group(group, allocation, 0, 2) for one
                                                    allocation with two GPUs (the call _add_worker_group never makes:
                                                    split_allocation_per_gpu gives one GPU per split). Result RuntimeError

<group> is the worker group id the autoscaler gave (the WorkerGroup id). <placement> is
`<node>:<gpu index>.<gpu index>...`, one part per allocation, joined by '+' (for example
`n1:0.1.2.3+n2:0.1.2.3.4.5.6.7`); the GPU indices are the allocator's public indices. The
replay builds the group from it, and the generator checks it against the upstream WorkerGroup.
<result> is None or the exception class name (RuntimeError, ValueError). <origin> is '-' for None or a node name.
<outputs> is '-' for none or '<i>+<j>' (the output reference ids).

<state> is one line with the fields, in order:
    t=<ms> q=[<task ids>] done=[<output ids>@<origin>,...] null=<n> comp=<n> dyn=<n> meta=<n>
    slots=<slots_per_actor> used=<n> empty=<n> ready=<n> running=<n> idle=<n> free=<0|1> work=<0|1>
    pend=<num_pending_actors> actors=<num_actors> tried=<n> failed=<n> nodes=[<node,...>]
    pn=[<node>:<worker>,...] wn=[<node>:<worker>|<worker>,...] pa=[<worker>@<node>,...]
    tc=[<group>,...] td=[<group>,...] wg=[<group>:<READY|WAITING>:<actors>,...]
    r=[<worker>@<node>:<primary>:<slot>/<slot>/...:idle,<since ms>|busy,...]
    ports=[<node>:<port>|<port>,...] env=[<worker>:<K=V;K=V>,...]
A slot is '-' when empty, else the task's input ids ('t3+t4'). An origin of None prints as '-'. primary is 1 when
the actor's rank is 0 (upstream line 1283). nodes is sorted; wg actors are sorted; ports lists every node that has
ever had a port registered (sorted), with its used ports in ascending order. env lists the environment of the actors
created by this operation only (sorted by worker id, keys sorted), as upstream passed it to .options(runtime_env=...).

Branch coverage measured on the upstream code while generating is printed to stderr, and the run fails
(GeneratorError) when a required branch is not reached.
"""

import importlib.metadata
import random
import sys
import uuid

import portpicker
import ray
import ray.util
import ray.util.scheduling_strategies as _scheduling_strategies

from cosmos_xenna.pipelines.private import allocator, autoscaling_algorithms, data_structures, resources
from cosmos_xenna.ray_utils import actor_pool, stage, stage_worker

EXPECTED_UPSTREAM_VERSION = "0.2.0"
GENERATOR_SEED = 20261211

NODE_NAMES = ["n1", "n2"]
NODE_NUMBER = {"n1": 1, "n2": 2}
GPUS_PER_NODE = 8
NODE_CPUS = 16.0
CPUS_PER_GPU = 1.0
TICK_STEPS = [0, 0.25, 0.5, 1.0, 2.0, 1.25, 30.0]
MIN_SCENARIOS = 12
MIN_STEPS = 300
PROBE_RENDEZVOUS = ("10.0.0.9", 29500)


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
    """The Ray side finishes a setup call: it succeeds, or ray.get raises. A call's result is fixed by its first completion."""
    if ref.done:
        return
    ref.done = True
    if failed:
        ref.error = RuntimeError("injected setup failure")


# ---- stand-ins (see the module docstring, items 1 and 2) ----

class Standins:
    node = None  # the node the current rendezvous call runs on
    attempt = 0  # picks made by the current rendezvous call
    released = set()  # (node, port) pairs released by _delete_worker_group in the current scenario


def stand_in_get_node_ip_address():
    Standins.attempt = 0  # a rendezvous call starts with its ip lookup (upstream line 386)
    return "10.0.0.%d" % NODE_NUMBER[Standins.node]


def stand_in_pick_unused_port():
    Standins.attempt += 1
    return 20000 + 100 * NODE_NUMBER[Standins.node] + Standins.attempt


# ---- Ray boundary (see the module docstring, items 3 to 8) ----

class FakeRemoteCall:
    """The .options(...).remote(...) of _get_rendevous_params_for_node: the function body runs in this process."""

    def __init__(self, function, kwargs):
        self.function = function
        self.kwargs = kwargs

    def remote(self, *args):
        Standins.node = self.kwargs["scheduling_strategy"].node_id
        try:
            return ref_value(self.function(*args))
        except Exception as exc:  # the error of the remote call, raised by ray.get
            return ref_value_error(exc)


class FakeRemoteFunction:
    def __init__(self, function):
        self.function = function

    def options(self, **kwargs):
        return FakeRemoteCall(self.function, kwargs)


class FakeActor:
    """The actor's side of process_data: a queue of tasks, started and completed by the driver."""

    def __init__(self, worker_id):
        self.worker_id = worker_id
        self.queue = []  # [{keys, started, done, task_id, dyn}]
        self.starts = 0

    def process_data(self, task_data):
        dyn = Ref("dynamic")
        self.queue.append({"keys": tuple(task_data.data_refs), "started": False, "done": False,
                           "task_id": None, "dyn": dyn})
        return dyn

    def start_oldest(self, task_id):
        for entry in self.queue:
            if not entry["started"] and not entry["done"]:
                self.starts += 1
                entry["started"] = True
                entry["task_id"] = self.starts
                return
        raise GeneratorError("worker %s has no queued task to start" % self.worker_id)

    def finish(self, task_id, output_ids, further):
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
                should_restart_worker=False,
                failures_return_nones=False,
            ),
            task_data_info=stage_worker.TaskDataInfo(serialized_input_size=0),
            num_returns=len(out_refs),
        )
        entry["dyn"].done = True
        entry["dyn"].value = [ref_value(metadata)] + out_refs
        entry["done"] = True


class FakeMethod:
    def __init__(self, name, handle):
        self.name = name
        self.handle = handle

    def remote(self, *args):
        if self.name == "setup_on_node":
            return Ref("node_setup")
        if self.name == "setup":
            return Ref("setup")
        if self.name == "process_data":
            return self.handle.actor.process_data(args[0])
        raise GeneratorError("unexpected actor method " + self.name)


class FakeHandle:
    """ActorHandle stand-in: keeps the metadata upstream built and the runtime env it passed."""

    def __init__(self, metadata, env_vars):
        self.metadata = metadata
        self.env_vars = env_vars
        self.actor = FakeActor(metadata.worker_id)
        for name in ("setup_on_node", "setup", "process_data"):
            setattr(self, name, FakeMethod(name, self))


class FakeOptions:
    def __init__(self, registry, kwargs):
        self.registry = registry
        self.kwargs = kwargs

    def remote(self, stage_interface, params, name, metadata):
        env_vars = dict(self.kwargs["runtime_env"]["env_vars"])
        handle = FakeHandle(metadata, env_vars)
        self.registry[metadata.worker_id] = handle
        return handle


class FakeStageWorker:
    """stage_worker.StageWorker stand-in: .options(...) is a class attribute upstream."""

    registry = {}

    @classmethod
    def options(cls, **kwargs):
        return FakeOptions(cls.registry, kwargs)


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
                raise value.error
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
        handle.actor.queue = []  # a deleted actor never finishes its queued tasks

    def fake_cancel(ref):
        pass

    ray.get = fake_get
    ray.wait = fake_wait
    ray.kill = fake_kill
    ray.cancel = fake_cancel
    ray.util.get_node_ip_address = stand_in_get_node_ip_address
    portpicker.pick_unused_port = stand_in_pick_unused_port
    _scheduling_strategies.NodeAffinitySchedulingStrategy = FakeNodeAffinity
    stage_worker.StageWorker = FakeStageWorker
    actor_pool.Counter = FakeCounter
    actor_pool.time = FakeTime
    actor_pool._get_rendevous_params_for_node = FakeRemoteFunction(actor_pool._get_rendevous_params_for_node._function)


class Coverage:
    """Counters for the upstream branches the fixture is meant to reach (stderr only)."""

    def __init__(self):
        self.counts = {}

    def add(self, name, value=1):
        self.counts[name] = self.counts.get(name, 0) + value

    def report(self):
        required = [
            # SPMD placement (upstream lines 779-805, 659-740)
            "spmd_single_node_group", "spmd_multi_node_group", "groups_live_together", "create_queue_multi",
            # rendezvous (lines 368-391, 747-777) and the port registry
            "port_retry", "port_reused", "port_released",
            # completion (lines 1283, 1442)
            "primary_result", "nonprimary_result",
            # the one-GPU check (lines 691-694)
            "gpu_mismatch",
            # SPMD does not restart long-running actors (line 988)
            "lifetime_restart_disabled",
            # deletion (lines 1102-1114) and the setup states
            "delete_with_tasks", "delete_pending", "delete_ready", "delete_waiting", "node_setup_waiters",
            "setup_failed", "node_setup_failed",
        ]
        missing = [name for name in required if self.counts.get(name, 0) == 0]
        summary = ", ".join("%s=%d" % (k, v) for k, v in sorted(self.counts.items()))
        print("coverage: " + summary, file=sys.stderr)
        if missing:
            raise GeneratorError("fixture did not reach: " + ", ".join(missing))


def instrument(coverage):
    """Wraps upstream methods with counters. The wrappers call the originals unchanged."""
    pool_cls = actor_pool.ActorPool

    original_add = pool_cls._add_worker_group

    def add_group(self, worker):
        original_add(self, worker)
        if len(worker.allocations) > 1:
            coverage.add("spmd_multi_node_group")
        else:
            coverage.add("spmd_single_node_group")
        if len(self._worker_groups) >= 2:
            coverage.add("groups_live_together")

    pool_cls._add_worker_group = add_group

    original_find = pool_cls._find_rendevous_params_for_worker_group

    def find_rendezvous(self, worker):
        result = original_find(self, worker)
        if Standins.attempt > 1:
            coverage.add("port_retry")
        node = worker.allocations[0].node
        if (node, result.master_port) in Standins.released:
            coverage.add("port_reused")
        return result

    pool_cls._find_rendevous_params_for_worker_group = find_rendezvous

    registry_cls = actor_pool.ClusterPortRegistry
    original_clear = registry_cls.clear_port

    def clear_port(self, node_id, group_id):
        before = self.get_used_ports_for_node(node_id)
        original_clear(self, node_id, group_id)
        for port in before - self.get_used_ports_for_node(node_id):
            Standins.released.add((node_id, port))
            coverage.add("port_released")

    registry_cls.clear_port = clear_port

    original_delete = pool_cls._delete_worker_group

    def delete(self, group_id):
        busy = sum(a.num_used_slots for a in self._ready_actors.values() if a.metadata.worker_group_id == group_id)
        if busy:
            coverage.add("delete_with_tasks")
        ready_before = [a.metadata.worker_id for a in self._ready_actors.values()
                        if a.metadata.worker_group_id == group_id]
        pending_before = [a.metadata.worker_id for a in self._pending_actors.values()
                          if a.metadata.worker_group_id == group_id]
        if ready_before:
            coverage.add("delete_ready")
        if pending_before:
            coverage.add("delete_pending")
        return original_delete(self, group_id)

    pool_cls._delete_worker_group = delete

    original_process = pool_cls._process_completed_task

    def completed(self, actor, slot_num, is_primary):
        if is_primary:
            coverage.add("primary_result")
        else:
            coverage.add("nonprimary_result")
        return original_process(self, actor, slot_num, is_primary)

    pool_cls._process_completed_task = completed

    original_restart = pool_cls._maybe_restart_long_running_actor

    def restart(self):
        lifetime_s = self._params.worker_max_lifetime_m * 60
        old = [a for a in self._ready_actors.values() if FakeTime.now - a.start_time > lifetime_s]
        before = self._last_actor_restart_time
        result = original_restart(self)
        if self._params.worker_max_lifetime_m > 0 and old and self._last_actor_restart_time == before:
            coverage.add("lifetime_restart_disabled")
        return result

    pool_cls._maybe_restart_long_running_actor = restart

    original_adjust = pool_cls._adjust_actors

    def adjust(self):
        if len(self._worker_groups_to_create) > 1:
            coverage.add("create_queue_multi")
        return original_adjust(self)

    pool_cls._adjust_actors = adjust

    original_waiting = pool_cls._add_actor_to_waiting_list

    def waiting(self, actor, metadata):
        coverage.add("node_setup_waiters")
        return original_waiting(self, actor, metadata)

    pool_cls._add_actor_to_waiting_list = waiting

    original_actor_move = pool_cls._move_pending_actor_to_ready_or_handle_failure

    def actor_move(self, actor_id):
        try:
            original_actor_move(self, actor_id)
        except RuntimeError:
            coverage.add("setup_failed")
            raise

    pool_cls._move_pending_actor_to_ready_or_handle_failure = actor_move

    original_node_move = pool_cls._move_pending_node_actor_to_pending

    def node_move(self, node_id):
        try:
            original_node_move(self, node_id)
        except RuntimeError:
            coverage.add("node_setup_failed")
            raise

    pool_cls._move_pending_node_actor_to_pending = node_move

    original_try_waiting = pool_cls._try_delete_waiting_for_node_setup_actor

    def try_waiting(self, actor_id):
        deleted = original_try_waiting(self, actor_id)
        if deleted:
            coverage.add("delete_waiting")
        return deleted

    pool_cls._try_delete_waiting_for_node_setup_actor = try_waiting


# ---- state formatting (the fixture's <state>) ----

def format_keys(keys):
    return "+".join(k if isinstance(k, str) else k.label for k in keys)


def live_workers(pool):
    live = set(pool._ready_actors.keys())
    live.update(pool._pending_actors.keys())
    live.update(a.metadata.worker_id for a in pool._pending_node_actors.values())
    for waiting_list in pool._actors_waiting_for_node_setup.values():
        live.update(a.metadata.worker_id for a in waiting_list)
    return live


def env_text(env_vars):
    return ";".join("%s=%s" % (key, env_vars[key]) for key in sorted(env_vars))


def state_line(pool, created):
    queued = "|".join(format_keys(t.task_data) for t in pool._task_queue)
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
        primary = "1" if actor.metadata.rank in (None, 0) else "0"
        actors.append("%s@%s:%s:%s:%s" % (actor.metadata.worker_id, actor.metadata.allocation.node, primary,
                                          slot_text, idle))
    nodes = ",".join(sorted(pool._nodes_with_completed_setups))
    pending_nodes = ",".join("%s:%s" % (node, a.metadata.worker_id) for node, a in pool._pending_node_actors.items())
    waiting = ",".join("%s:%s" % (node, "|".join(a.metadata.worker_id for a in lst))
                       for node, lst in pool._actors_waiting_for_node_setup.items())
    pending_actors = ",".join("%s@%s" % (a.metadata.worker_id, a.metadata.allocation.node)
                              for a in pool._pending_actors.values())
    to_create = ",".join(g.id for g in pool._worker_groups_to_create)
    to_delete = ",".join(g.id for g in pool._worker_groups_to_delete)
    registry = pool._cluster_port_registry._port_registry
    ports = ",".join("%s:%s" % (node, "|".join(str(p) for p in sorted(registry[node].get_used_ports())))
                     for node in sorted(registry))
    env = ",".join("%s:%s" % (worker, env_text(FakeStageWorker.registry[worker].env_vars))
                   for worker in sorted(created))
    return ("t=%d q=[%s] done=[%s] null=%d comp=%d dyn=%d meta=%d slots=%d used=%d empty=%d "
            "ready=%d running=%d idle=%d free=%d work=%d pend=%d actors=%d tried=%d failed=%d nodes=[%s] "
            "pn=[%s] wn=[%s] pa=[%s] tc=[%s] td=[%s] wg=[%s] r=[%s] ports=[%s] env=[%s]") % (
        int(round(FakeTime.now * 1000)), queued, done, pool._num_null_tasks, pool._num_completed_tasks,
        pool._num_dynamically_spawned_tasks, len(pool.task_extra_data), pool.slots_per_actor,
        pool.num_used_slots, pool.num_empty_slots, pool.num_ready_actors, pool.num_running_actors,
        pool.num_idle_actors, 1 if pool.has_free_slots() else 0, 1 if pool.has_work_or_completed else 0,
        pool.num_pending_actors, pool.num_actors, pool._num_actors_tried_to_start,
        pool._num_actors_failed_to_start, nodes, pending_nodes, waiting, pending_actors, to_create, to_delete,
        groups, ",".join(actors), ports, env)


# ---- the scenario driver ----

def make_cluster():
    nodes = {}
    for name in NODE_NAMES:
        gpus = [resources.GpuResources(index=i, uuid_=uuid.UUID(int=NODE_NUMBER[name] * 1000 + i + 1),
                                       used_fraction=0.0) for i in range(GPUS_PER_NODE)]
        nodes[name] = resources.NodeResources(used_cpus=0.0, total_cpus=NODE_CPUS, gpus=gpus, name=name)
    return resources.ClusterResources(nodes=nodes)


def placement_text(allocations, worker_allocator):
    """`<node>:<gpu index>.<gpu index>` per allocation, joined by '+', with the allocator's public GPU indices."""
    parts = []
    for internal in allocations:
        public = resources.WorkerResources.from_internal(internal, worker_allocator)
        parts.append("%s:%s" % (internal.node, ".".join(str(gpu.index) for gpu in public.gpus)))
    return "+".join(parts)


class Driver:
    def __init__(self, coverage):
        self.coverage = coverage
        self.pool = None
        self.allocator = None
        self.groups = {}  # group id -> (WorkerGroup, placement)
        self.group_order = []
        self.task_id = 0
        self.output_id = 0
        self.ops = 0
        self.spec = None

    def begin(self, spec):
        """Builds the cluster, asks the upstream autoscaler for the groups, and creates the pool."""
        self.spec = spec
        cluster = make_cluster()
        self.allocator = allocator.WorkerAllocator.make(cluster)
        shape = resources.Resources(cpus=CPUS_PER_GPU, gpus=spec["gpus"], is_spmd=True).to_worker_shape(cluster)
        problem = data_structures.Problem(cluster, [
            data_structures.ProblemStage("spmd", 1, shape, spec["requested"], None)])
        state = data_structures.ProblemState([data_structures.ProblemStageState("spmd", [], 1, False)])
        estimates = autoscaling_algorithms.Estimates([autoscaling_algorithms.Estimate(1.0, 1.0)])
        solution = autoscaling_algorithms.run_fragmentation_autoscaler(
            problem, state, estimates, 1.0, autoscaling_algorithms.WorkerIdFactory())
        stages = solution.stages
        if len(stages) != 1 or len(stages[0].new_workers) != spec["requested"]:
            raise GeneratorError("autoscaler did not give %d workers for scenario %s" % (spec["requested"],
                                                                                          spec["name"]))
        # The autoscaler's placements are the upstream ones, but the order of its groups and of the allocations
        # inside a group comes from Rust hash maps and changes from one process to the next. The same placements are
        # therefore put in a canonical order: allocations by node name, groups by placement text, ids 0, 1, ...
        # Each group is rebuilt from its upstream allocations (ProblemWorkerGroupState.make -> to_worker_group).
        placed = [sorted(pw.resources, key=lambda allocation: allocation.node) for pw in stages[0].new_workers]
        placed.sort(key=lambda allocations: placement_text(allocations, self.allocator))
        self.groups = {}
        self.group_order = []
        for index, allocations in enumerate(placed):
            worker_group = data_structures.ProblemWorkerGroupState.make(str(index), allocations).to_worker_group(
                "spmd")
            self.groups[worker_group.id] = (worker_group, placement_text(allocations, self.allocator))
            self.group_order.append(worker_group.id)
        self.task_id = 0
        self.output_id = 0
        Standins.released = set()
        FakeTime.now = 0.0
        FakeStageWorker.registry = {}
        Standins.node = None
        Standins.attempt = 0
        params = stage.Params(shape=shape, slots_per_actor=spec["slots"], stage_batch_size=spec["batch"],
                              name="pool", worker_max_lifetime_m=spec["lifetime"],
                              worker_restart_interval_m=spec["interval"], max_setup_failure_percentage=None)
        pool_params = actor_pool.PoolParams(enable_work_stealing=False, work_steal_idle_threshold_s=1.0,
                                            max_tasks_to_poll_per_chunk=spec["poll"])
        if not params.shape.is_spmd():
            raise GeneratorError("the stage shape is not SPMD")
        self.pool = actor_pool.ActorPool(self.allocator, actor_pool.ClusterPortRegistry(), None, params, "pool",
                                         None, pool_params)
        return ["# scenario %s: gpus=%d requested=%d slots=%d batch=%d poll=%d lifetime=%d interval=%d" % (
            spec["name"], spec["gpus"], spec["requested"], spec["slots"], spec["batch"], spec["poll"],
            spec["lifetime"], spec["interval"])] + [
            "#   group %s %s" % (gid, self.groups[gid][1]) for gid in self.group_order]

    def run(self, op):
        """Executes one operation, prints its line, and returns the result text."""
        before = set(FakeStageWorker.registry)
        result = self.execute(op)
        created = set(FakeStageWorker.registry) - before
        self.ops += 1
        print("%s => %s | %s" % (op, result, state_line(self.pool, created)))
        return result

    def execute(self, op):
        try:
            return self._execute(op)
        except GeneratorError:
            raise
        except Exception as exc:  # an upstream exception is part of the observation
            if isinstance(exc, ValueError):
                return "ValueError"
            if isinstance(exc, RuntimeError):
                if "exactly one GPU" in str(exc):
                    self.coverage.add("gpu_mismatch")
                return "RuntimeError"
            raise GeneratorError("%s raised %r" % (op, exc)) from exc

    def group_for(self, group_id, placement):
        if group_id not in self.groups:
            raise GeneratorError("no autoscaler group " + group_id)
        worker_group, expected = self.groups[group_id]
        if expected != placement:
            raise GeneratorError("placement of %s is %s, not %s" % (group_id, expected, placement))
        return worker_group

    def _execute(self, op):
        tokens = op.split(" ")
        name = tokens[0]
        if name == "new":
            # The pool is created by begin(); the line records the scenario's parameters.
            expected = "new %d %d %d %d %d" % (self.spec["slots"], self.spec["batch"], self.spec["poll"],
                                               self.spec["lifetime"], self.spec["interval"])
            if op != expected:
                raise GeneratorError("new does not match the scenario: " + op)
            return "None"
        if name == "tick":
            FakeTime.now += float(tokens[1])
            return "None"
        if name == "add":
            self.task_id = max(self.task_id, int(tokens[1]))
            origin = None if tokens[2] == "-" else tokens[2]
            self.pool.add_task(actor_pool.Task([Ref("input", "t" + tokens[1])], origin))
            return "None"
        if name == "slots":
            self.pool.set_num_slots_per_actor(int(tokens[1]))
            return "None"
        if name == "grow":
            self.pool.maybe_increase_slots_per_actor(int(tokens[1]))
            return "None"
        if name in ("create", "request"):
            worker_group = self.group_for(tokens[1], tokens[2])
            self.pool.add_actor_to_create(worker_group)
            if name == "create":
                self.pool.update()
            return "None"
        if name == "rmreq":
            worker_group = self.group_for(tokens[1], self.groups[tokens[1]][1])
            self.pool.add_actor_to_delete(worker_group)
            self.pool.update()
            return "None"
        if name == "delete":
            self.pool._delete_worker_group(tokens[1])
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
            return "None"
        if name == "schedule":
            self.pool._schedule_new_tasks()
            return "None"
        if name == "start":
            self._actor(tokens[1]).start_oldest(int(tokens[2]))
            return "None"
        if name == "complete":
            worker_id, task_id, n, outputs = tokens[1], int(tokens[2]), int(tokens[3]), tokens[4]
            further = tokens[5] == "1"
            output_ids = [] if outputs == "-" else outputs.split("+")
            if len(output_ids) != n:
                raise GeneratorError("complete: n does not match the outputs")
            self._actor(worker_id).finish(task_id, output_ids, further)
            return "None"
        if name == "drain":
            while self.pool.completed_tasks:
                self.pool.completed_tasks.popleft()
            return "None"
        if name == "mismatch":
            return self._mismatch(tokens[1])
        raise GeneratorError("unknown op: " + op)

    def _mismatch(self, placement):
        """_create_actor_for_worker_group for an allocation with two GPUs (upstream lines 691-694)."""
        node, indices = placement.split(":")
        gpu_indices = [int(x) for x in indices.split(".")]
        for index in gpu_indices:
            if self.allocator.get_gpu_index(node, index) != index:
                raise GeneratorError("the probe assumes GPU offset == index on %s" % node)
        gpus = [resources.GpuAllocationInternal(offset=index, used_fraction=1.0) for index in gpu_indices]
        internal = resources.WorkerResourcesInternal(node, CPUS_PER_GPU * len(gpus), gpus)
        probe = data_structures.ProblemWorkerGroupState.make("probe", [internal]).to_worker_group("spmd")
        standalone = actor_pool._WorkerGroup(probe, set(), actor_pool._WorkerGroupState.WAITING_FOR_SETUP,
                                             resources.NcclRendevousParams(master_addr=PROBE_RENDEZVOUS[0],
                                                                           master_port=PROBE_RENDEZVOUS[1]))
        self.pool._create_actor_for_worker_group(standalone, internal, 0, 2)
        return "None"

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
        handle = FakeStageWorker.registry.get(worker_id)
        if handle is None:
            raise GeneratorError("no actor named " + worker_id)
        return handle.actor

    # ---- state inspection used by the chooser and by the prefixes ----

    def members(self, group_id):
        """The live actors of a group, in rank order."""
        live = live_workers(self.pool)
        handles = [h for worker, h in FakeStageWorker.registry.items()
                   if worker in live and h.metadata.worker_group_id == group_id]
        return [h.metadata.worker_id for h in sorted(handles, key=lambda h: h.metadata.rank)]

    def live_group_ids(self):
        ids = set(self.pool._worker_groups.keys())
        ids.update(g.id for g in self.pool._worker_groups_to_create)
        return ids

    def order_free(self, group_id):
        """True when the ready actors of the group hold identical task lists (see the module docstring)."""
        lists = set()
        for actor in self.pool._ready_actors.values():
            if actor.metadata.worker_group_id != group_id:
                continue
            keys = tuple(tuple(x.get_task.task.task_data[i].label for i in range(len(x.get_task.task.task_data)))
                         for x in actor.slots if x.has_task)
            if keys:
                lists.add(keys)
        return len(lists) <= 1

    def unfinished_started(self):
        out = []
        for worker_id in sorted(FakeStageWorker.registry):
            for entry in self._actor(worker_id).queue:
                if entry["started"] and not entry["done"]:
                    out.append((worker_id, entry["task_id"]))
        return out

    def queued(self):
        out = []
        for worker_id in sorted(FakeStageWorker.registry):
            actor = self._actor(worker_id)
            if any(not e["started"] and not e["done"] for e in actor.queue):
                out.append((worker_id, actor.starts + 1))
        return out


# ---- operations for the random part ----

def weighted(rng, weights):
    total = sum(w for _, w in weights)
    draw = rng.randrange(total)
    for name, weight in weights:
        if draw < weight:
            return name
        draw -= weight
    raise GeneratorError("weighted choice fell through")


OP_WEIGHTS = [("add", 16), ("tick", 10), ("create", 6), ("request", 3), ("setup", 14), ("setupfail", 3),
              ("rmreq", 2), ("update", 14), ("resize", 3), ("process", 8), ("schedule", 6), ("start", 10),
              ("complete", 12), ("slots", 2), ("delete", 3), ("drain", 2), ("mismatch", 2)]


def build_op(driver, rng, probes):
    pool = driver.pool
    live = driver.live_group_ids()
    free = [gid for gid in driver.group_order if gid not in live]
    candidates = {}
    candidates["add"] = "add %d %s" % (driver.task_id + 1, rng.choice(["-", "n1", "n2"]))
    candidates["tick"] = "tick " + str(rng.choice(TICK_STEPS))
    if free:
        gid = rng.choice(free)
        placement = driver.groups[gid][1]
        candidates["create"] = "create %s %s" % (gid, placement)
        if len(pool._worker_groups_to_create) < 2:
            candidates["request"] = "request %s %s" % (gid, placement)
    pending_workers = sorted(set(pool._pending_actors.keys()) |
                             set(a.metadata.worker_id for a in pool._pending_node_actors.values()))
    if pending_workers:
        worker = rng.choice(pending_workers)
        candidates["setup"] = "setup " + worker
        owner = worker in set(a.metadata.worker_id for a in pool._pending_node_actors.values())
        mode = rng.choice(["node", "setup"]) if owner else "setup"
        candidates["setupfail"] = "setupfail %s %s" % (worker, mode)
    deletable = [gid for gid in driver.group_order if gid in driver.live_group_ids()
                 and gid not in set(g.id for g in pool._worker_groups_to_create) and driver.order_free(gid)]
    if deletable:
        gid = rng.choice(deletable)
        candidates["rmreq"] = "rmreq " + gid
        candidates["delete"] = "delete " + gid
    candidates["update"] = "update"
    candidates["resize"] = "resize"
    candidates["process"] = "process"
    candidates["schedule"] = "schedule"
    queued = driver.queued()
    if queued:
        worker_id, task_id = rng.choice(queued)
        candidates["start"] = "start %s %d" % (worker_id, task_id)
    started = driver.unfinished_started()
    if started:
        worker_id, task_id = rng.choice(started)
        n = rng.choice([0, 1, 2])
        outputs = "-"
        if n:
            ids = []
            for _ in range(n):
                driver.output_id += 1
                ids.append(str(driver.output_id))
            outputs = "+".join(ids)
        further = 1 if rng.random() < 0.85 else 0
        candidates["complete"] = "complete %s %d %d %s %d" % (worker_id, task_id, n, outputs, further)
    candidates["slots"] = "slots %d" % (pool.slots_per_actor + rng.choice([0, 1, 1]))
    candidates["drain"] = "drain"
    candidates["mismatch"] = "mismatch " + rng.choice(probes)
    weights = [(op, weight) for op, weight in OP_WEIGHTS if op in candidates]
    return candidates[weighted(rng, weights)]


# ---- scenario prefixes: forced operations that reach the branches random choice may miss ----

def ready_group(d, group_id):
    """Creates a group and completes its setups in rank order: every actor ends READY."""
    d.run("create %s %s" % (group_id, d.groups[group_id][1]))
    for worker in d.members(group_id):
        d.run("setup " + worker)


def prefix_quad(d):
    ready_group(d, "0")
    ready_group(d, "1")
    ready_group(d, "2")
    ready_group(d, "3")


def prefix_octo(d):
    ready_group(d, "0")
    ready_group(d, "1")
    d.run("add 1 -")
    d.run("add 2 n1")
    d.run("add 3 -")
    d.run("update")
    for worker in d.members("0")[:2]:
        d.run("start %s 1" % worker)


def prefix_cross(d):
    ready_group(d, "0")
    d.run("add 1 n1")
    d.run("update")
    members = d.members("0")
    for worker in members:
        d.run("start %s 1" % worker)
    d.run("complete %s 1 1 1 1" % members[8])  # rank 8: first actor of the second node, not primary
    d.run("process")
    d.run("complete %s 1 2 2+3 1" % members[0])  # rank 0: primary, its result is counted
    d.run("process")


def prefix_reuse(d):
    ready_group(d, "0")
    ready_group(d, "2")
    d.run("delete 0")  # releases 20101 on n1
    ready_group(d, "0")  # the first pick of n1 is free again: the port is reused


def prefix_lifetime(d):
    ready_group(d, "0")
    d.run("tick 65.0")
    d.run("update")  # SPMD: no restart, although the group is older than one minute (line 988)
    d.run("add 1 -")
    d.run("update")


def prefix_mismatch(d):
    ready_group(d, "0")
    d.run("mismatch n1:0.1")  # RuntimeError: one GPU per actor (lines 691-694)
    d.run("create 1 " + d.groups["1"][1])
    d.run("mismatch n2:4.5")
    d.run("update")


def prefix_primary(d):
    ready_group(d, "0")
    d.run("add 1 n1")
    d.run("update")
    members = d.members("0")
    for worker in members:
        d.run("start %s 1" % worker)
    d.run("complete %s 1 1 1 1" % members[3])  # rank 3: not primary, the result is not counted
    d.run("process")
    d.run("complete %s 1 2 2+3 1" % members[0])  # rank 0: counted
    d.run("process")
    d.run("drain")


def prefix_setupfail(d):
    d.run("create 0 " + d.groups["0"][1])
    members = d.members("0")
    d.run("setupfail %s node" % members[0])  # the node setup fails: group 0 is deleted (lines 939-959)
    d.run("create 1 " + d.groups["1"][1])
    members = d.members("1")
    d.run("setup %s" % members[0])
    d.run("setupfail %s setup" % members[1])  # the actor setup fails: group 1 is deleted (lines 843-849)
    d.run("create 2 " + d.groups["2"][1])


def prefix_delete_busy(d):
    ready_group(d, "0")
    ready_group(d, "1")
    d.run("add 1 -")
    d.run("add 2 -")
    d.run("update")
    d.run("delete 0")  # ready actors hold identical task lists: requeued in slot order (lines 1140-1152)


def prefix_waiting(d):
    # Group 0 takes the node setup of n1; the actors of groups 2 and 3 queue behind it (one creation batch).
    d.run("create 0 " + d.groups["0"][1])
    d.run("request 2 " + d.groups["2"][1])
    d.run("request 3 " + d.groups["3"][1])
    d.run("update")  # two queued creations: applied last queued first (create_queue_multi)
    d.run("delete 2")  # only waiting actors of n1: removed from the waiting list (lines 1190-1216)
    d.run("delete 0")  # the node setup actor of n1 is removed; its own waiters go with the group


SCENARIOS = [
    dict(name="quad", gpus=4, requested=4, slots=2, batch=1, poll=8, lifetime=0, interval=1, steps=50,
         prefix=prefix_quad),
    dict(name="octo", gpus=8, requested=2, slots=1, batch=1, poll=8, lifetime=0, interval=1, steps=50,
         prefix=prefix_octo),
    dict(name="cross", gpus=16, requested=1, slots=2, batch=1, poll=8, lifetime=0, interval=1, steps=50,
         prefix=prefix_cross),
    dict(name="reuse", gpus=4, requested=4, slots=2, batch=1, poll=8, lifetime=0, interval=1, steps=40,
         prefix=prefix_reuse),
    dict(name="lifetime", gpus=4, requested=4, slots=2, batch=1, poll=8, lifetime=1, interval=1, steps=40,
         prefix=prefix_lifetime),
    dict(name="mismatch", gpus=4, requested=4, slots=2, batch=1, poll=8, lifetime=0, interval=1, steps=40,
         prefix=prefix_mismatch),
    dict(name="primary", gpus=4, requested=4, slots=2, batch=1, poll=4, lifetime=0, interval=1, steps=50,
         prefix=prefix_primary),
    dict(name="setupfail", gpus=4, requested=4, slots=1, batch=1, poll=8, lifetime=0, interval=1, steps=40,
         prefix=prefix_setupfail),
    dict(name="busy", gpus=8, requested=2, slots=2, batch=1, poll=2, lifetime=0, interval=1, steps=40,
         prefix=prefix_delete_busy),
    dict(name="waiting", gpus=4, requested=4, slots=1, batch=1, poll=8, lifetime=0, interval=1, steps=30,
         prefix=prefix_waiting),
    dict(name="random4", gpus=4, requested=4, slots=2, batch=1, poll=8, lifetime=0, interval=1, steps=70,
         prefix=None),
    dict(name="random8", gpus=8, requested=2, slots=2, batch=2, poll=8, lifetime=0, interval=1, steps=70,
         prefix=None),
    dict(name="random16", gpus=16, requested=1, slots=3, batch=1, poll=8, lifetime=0, interval=1, steps=60,
         prefix=None),
]


def main():
    version = importlib.metadata.version("cosmos-xenna")
    if version != EXPECTED_UPSTREAM_VERSION:
        print("expected cosmos-xenna %s, found %s" % (EXPECTED_UPSTREAM_VERSION, version), file=sys.stderr)
        return 2
    if len(SCENARIOS) < MIN_SCENARIOS:
        raise GeneratorError("need at least %d scenarios" % MIN_SCENARIOS)
    install_fakes()
    coverage = Coverage()
    instrument(coverage)
    print("# cosmos-xenna 0.2.0 ActorPool in SPMD mode, generated by")
    print("# tools/fixtures/cosmos_spmd/gen_fixture.py. Replayed by tests/cosmos_xenna_spmd_test.cc.")
    print("# One line per operation: <op> => <result> | <state>. Lines starting with '#' are comments.")
    total = 0
    for index, spec in enumerate(SCENARIOS):
        rng = random.Random(GENERATOR_SEED + 7919 * index)
        driver = Driver(coverage)
        for line in driver.begin(spec):
            print(line)
        driver.run("new %d %d %d %d %d" % (spec["slots"], spec["batch"], spec["poll"], spec["lifetime"],
                                             spec["interval"]))
        if spec["prefix"] is not None:
            spec["prefix"](driver)
        probes = ["n1:0.1", "n2:0.1", "n2:6.7"]
        for _ in range(spec["steps"]):
            driver.run(build_op(driver, rng, probes))
        total += driver.ops
    print("generated %d operations" % total, file=sys.stderr)
    if total < MIN_STEPS:
        raise GeneratorError("only %d operations, need %d" % (total, MIN_STEPS))
    coverage.report()
    return 0


if __name__ == "__main__":
    sys.exit(main())
