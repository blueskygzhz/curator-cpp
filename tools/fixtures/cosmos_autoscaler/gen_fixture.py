#!/usr/bin/env python3
"""Generate tests/fixtures/cosmos_autoscaler_fixture.txt from the upstream cosmos-xenna 0.2.0 Autoscaler.

Development-time tool. It needs the installed cosmos_xenna 0.2.0 package (with its Rust extension). The C++
port is checked against the output by tests/cosmos_xenna_autoscaler_test.cc, which replays every line.

What runs unmodified upstream:
  * streaming.Autoscaler (__init__, add_measurements, start_autoscale_calculation,
    apply_autoscale_result_if_ready), streaming._make_problem_from_pipeline_spec, and the Rust
    FragmentationBasedAutoscaler and WorkerAllocator behind them.
What is replaced (the parts the autoscaler only reads or writes):
  * ray_utils.actor_pool.ActorPool -> FakePool: name, slots_per_actor, set_num_slots_per_actor (same
    RuntimeError on lowering), add_actor_to_create, add_actor_to_delete. It records the calls.
  * time.time() -> a clock that holds the value of the current round.
  * ThreadPoolExecutor(max_workers=1) -> the real executor, but the algorithm call waits on an Event
    (the gate). A round is "inline" (gate open, result waited for before apply) or "deferred" (gate closed
    until the result has been checked as not ready). Both give the same sequence on every run.
  * Between rounds the driver does what ActorPool.update() does: remove the deleted worker groups from the
    allocator, then add the created ones.

Case = one Autoscaler with a cluster, a pipeline spec, initial worker groups and 2-4 rounds. Each round
optionally adds measurements, then starts a calculation (twice: the second start must be skipped), applies it
(before it is ready, then after), and records the Problem, the states and the Solution field by field.

Determinism. Upstream keeps workers and nodes in Rust HashMaps. When two outcomes tie (for example two
identical nodes), the per-process hash seed decides which one comes out, so one run can differ from another.
A case is written only when REPEATS fresh runs in this process give the same transcript. Cases that differ are
rejected and counted (they are not in the fixture). Two orders are canonical in the output:
  * GROUP lines of a stage are sorted by worker id (Rust HashMap order in get_workers_in_stage).
  * DELETED and DELETE lines are sorted by worker id (the deletion list is built from a HashMap).
New workers keep the Solution order. The C++ replay uses the same rules.

Usage: python3 tools/fixtures/cosmos_autoscaler/gen_fixture.py [output_path]
Default output: tests/fixtures/cosmos_autoscaler_fixture.txt (relative to the repository root).
The output is plain ASCII with LF line ends and no timestamps; running the script again gives the same bytes.
"""

import json
import os
import sys
import threading
import uuid
from concurrent import futures

from cosmos_xenna.pipelines.private import allocator, data_structures, resources, specs
from cosmos_xenna.pipelines.private import streaming
from cosmos_xenna.ray_utils import stage_worker

N_CASES = 120
REPEATS = 24
MAX_ATTEMPTS = 20
SEED = 20261209

CLASS_NAMES = ["Decode", "Tokenize", "Embed", "Score", "Filter", "Write", "Resize", "Caption"]


class _Clock:
    """Stands in for the `time` module inside streaming.py. time() returns the current round's time."""

    now = 0.0

    def time(self):
        return _Clock.now


streaming.time = _Clock()


def fmt(x):
    return "%.17g" % float(x)


class Lcg:
    """A 32-bit linear congruential generator. Only used to draw the case specs."""

    def __init__(self, seed):
        self.state = seed & 0xFFFFFFFF

    def next(self):
        self.state = (self.state * 1664525 + 1013904223) & 0xFFFFFFFF
        return self.state >> 8

    def below(self, n):
        return self.next() % n

    def pick(self, seq):
        return seq[self.below(len(seq))]

    def chance(self, num, den):
        return self.below(den) < num


class _StageBase(specs.Stage):
    """Upstream Stage subclass. The class name becomes the stage name (Stage NN - <class>)."""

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


class FakePool:
    """Stand-in for ray_utils.actor_pool.ActorPool. Records what apply() asks for."""

    def __init__(self, name, slots):
        self.name = name
        self._slots = slots
        self.effects = []

    @property
    def slots_per_actor(self):
        return self._slots

    def set_num_slots_per_actor(self, target):
        if target < self._slots:
            raise RuntimeError("Lowering slots per actor is not supported yet.")
        self._slots = target
        self.effects.append(("SET_SLOTS", target))

    def add_actor_to_create(self, worker):
        self.effects.append(("CREATE", worker))

    def add_actor_to_delete(self, worker):
        self.effects.append(("DELETE", worker))


class _GatedAlgorithm:
    """Wraps the upstream FragmentationBasedAutoscaler. autoscale() waits for the round's gate and keeps
    the Solution it returned, so the transcript can print it."""

    def __init__(self, inner, gate):
        self._inner = inner
        self._gate = gate
        self.last = None

    def update_with_measurements(self, time, measurements):
        return self._inner.update_with_measurements(time, measurements)

    def autoscale(self, time, state):
        self._gate.wait()
        solution = self._inner.autoscale(time, state)
        self.last = solution
        return solution


# ---------------------------------------------------------------------------
# Case specs (plain data, drawn from the LCG)
# ---------------------------------------------------------------------------


def gen_case(index, attempt):
    rng = Lcg(SEED + 1000003 * index + 7919 * attempt)
    nodes = []
    for j in range(rng.pick([1, 2, 2, 3, 3, 4])):
        ngpu = rng.pick([0, 1, 2, 2, 4, 8])
        nodes.append(
            {
                "name": "node-%d" % j,
                "cpus": float(rng.pick([8, 12, 16, 20, 24, 32])),
                "uuids": [str(uuid.UUID(int=((index * 8 + j) << 16) | (g + 1))) for g in range(ngpu)],
            }
        )
    has_gpu = any(len(n["uuids"]) > 0 for n in nodes)
    window = float(rng.pick([30, 60, 180]))
    min_points = rng.pick([1, 3, 5])

    stages = []
    for _ in range(rng.pick([1, 2, 2, 3, 3, 4])):
        kind = rng.pick(["cpu", "cpu", "frac", "frac", "whole", "spmd"]) if has_gpu else "cpu"
        if kind == "cpu":
            cpus, gpus, spmd = float(rng.pick([0.5, 1.0, 2.0, 3.0])), 0.0, False
        elif kind == "frac":
            cpus, gpus, spmd = float(rng.pick([0.5, 1.0, 2.0])), float(rng.pick([0.1, 0.25, 0.5, 0.75])), False
        elif kind == "whole":
            cpus, gpus, spmd = float(rng.pick([1.0, 2.0])), float(rng.pick([1, 2])), False
        else:
            cpus, gpus, spmd = float(rng.pick([1.0, 2.0])), float(rng.pick([2, 4])), True
        requested_mode = rng.pick(["none", "requested", "requested", "per_node"])
        stages.append(
            {
                "cls": rng.pick(CLASS_NAMES),
                "batch": rng.pick([1, 2, 4, 8]),
                "cpus": cpus,
                "gpus": gpus,
                "spmd": spmd,
                "num_workers": rng.pick([1, 2, 3, 4]) if requested_mode == "requested" else None,
                "wpn": rng.pick([0.5, 1.0, 2.0]) if requested_mode == "per_node" else None,
                "over": rng.pick([None, None, 0.5, 1.0, 1.5, 2.0]),
                "slots": rng.pick([1, 2, 4]),
            }
        )

    # Initial worker groups (non-SPMD stages). Groups that the cluster cannot take are dropped in run_case.
    groups = []
    for i, st in enumerate(stages):
        if st["spmd"]:
            continue
        for k in range(rng.pick([0, 1, 2, 2, 3, 4, 5])):
            node = nodes[rng.below(len(nodes))]
            ngpu = len(node["uuids"])
            if st["gpus"] == 0.0:
                gpu_allocs = []
            elif st["gpus"] < 1.0:
                if ngpu == 0:
                    continue
                gpu_allocs = [(rng.below(ngpu), st["gpus"])]
            else:
                need = int(st["gpus"])
                if ngpu < need:
                    continue
                gpu_allocs = [(g, 1.0) for g in range(need)]
            groups.append(
                {
                    "id": "init-%d-%d" % (i, k),
                    "stage": i,
                    "node": node["name"],
                    "cpus": st["cpus"] * rng.pick([1.0, 1.5, 2.0]),
                    "gpus": gpu_allocs,
                }
            )

    rounds = []
    for r in range(rng.pick([2, 3, 3, 4])):
        time = 1000.0 + 60.0 * r
        measure = rng.chance(3, 5)
        meas = []
        if measure:
            for _ in stages:
                tasks = []
                for _t in range(rng.below(7)):
                    dur = float(rng.pick([0.125, 0.25, 0.5, 1.0, 2.0]))
                    start = time - float(rng.pick([0.25, 0.5, 1.0, 2.0, 4.0, 8.0]))
                    tasks.append((start, start + dur, rng.pick([0, 1, 1, 2, 3])))
                meas.append(tasks)
        rounds.append(
            {
                "time": time,
                "mode": rng.pick(["inline", "inline", "deferred"]),
                "measure": measure,
                "meas": meas,
                "dones": [rng.chance(1, 6) for _ in stages],
                "extra_apply": rng.chance(1, 3),
            }
        )
    return {
        "index": index,
        "nodes": nodes,
        "window": window,
        "min_points": min_points,
        "stages": stages,
        "groups": groups,
        "rounds": rounds,
        "idle_apply": rng.chance(1, 4),
    }


# ---------------------------------------------------------------------------
# Text formatting
# ---------------------------------------------------------------------------


def stage_name(index, cls):
    return "Stage %02d - %s" % (index, cls)


def allocs_text(allocs):
    """allocs: WorkerResourcesInternal-like objects (node, cpus, gpus[offset, used_fraction])."""
    parts = []
    for a in allocs:
        gpus = ",".join("%d:%s" % (g.offset, fmt(g.used_fraction)) for g in a.gpus) or "-"
        parts.append("%s/%s/%s" % (a.node, fmt(a.cpus), gpus))
    return ";".join(parts) if parts else "-"


def spec_allocs_text(group):
    gpus = ",".join("%d:%s" % (o, fmt(f)) for o, f in group["gpus"]) or "-"
    return "%s/%s/%s" % (group["node"], fmt(group["cpus"]), gpus)


def shape_text(serialized):
    """WorkerShape serialized by serde: {"Variant": {field: value | {"bits": n}}}."""
    obj = json.loads(serialized)
    (variant, fields), = obj.items()
    items = []
    for key in sorted(fields):
        value = fields[key]
        if isinstance(value, dict):
            items.append("%s_bits=%d" % (key, value["bits"]))
        else:
            items.append("%s=%d" % (key, value))
    return variant + ":" + ",".join(items)


def sorted_groups(groups):
    return sorted(groups, key=lambda g: g.id)


# ---------------------------------------------------------------------------
# Running one case
# ---------------------------------------------------------------------------


def run_case(spec):
    """Runs the upstream Autoscaler for one case spec. Returns the transcript as a list of lines."""
    lines = []
    names = [stage_name(i, st["cls"]) for i, st in enumerate(spec["stages"])]
    nodes = {}
    for n in spec["nodes"]:
        gpus = [
            resources.GpuResources(index=g, uuid_=uuid.UUID(u), used_fraction=0.0)
            for g, u in enumerate(n["uuids"])
        ]
        nodes[n["name"]] = resources.NodeResources(
            used_cpus=0.0, total_cpus=n["cpus"], gpus=gpus, name=n["name"]
        )
    cluster = resources.ClusterResources(nodes=nodes)

    stage_specs = []
    for st in spec["stages"]:
        cls = type(st["cls"], (_StageBase,), {})
        required = resources.Resources(cpus=st["cpus"], gpus=st["gpus"], is_spmd=st["spmd"])
        stage_specs.append(
            specs.StageSpec(
                stage=cls(required, st["batch"]),
                num_workers=st["num_workers"],
                num_workers_per_node=st["wpn"],
                over_provision_factor=st["over"],
            )
        )
    config = specs.PipelineConfig(
        mode_specific=specs.StreamingSpecificSpec(
            autoscale_speed_estimation_window_duration_s=spec["window"],
            autoscale_speed_estimation_min_data_points=spec["min_points"],
        )
    )
    pipeline_spec = specs.PipelineSpec(input_data=[], stages=stage_specs, config=config)
    pools = [FakePool(names[i], st["slots"]) for i, st in enumerate(spec["stages"])]

    alloc = allocator.WorkerAllocator.make(cluster)
    kept_groups = []
    for g in spec["groups"]:
        # Upstream builds a WorkerGroup through ProblemWorkerGroupState (resources.WorkerGroup.make is not
        # exported by the installed Rust extension).
        worker = data_structures.ProblemWorkerGroupState.make(
            g["id"],
            [
                resources.WorkerResourcesInternal(
                    node=g["node"],
                    cpus=g["cpus"],
                    gpus=[resources.GpuAllocationInternal(offset=o, used_fraction=f) for o, f in g["gpus"]],
                )
            ],
        ).to_worker_group(names[g["stage"]])
        try:
            alloc.add_worker(worker)
        except Exception:  # the cluster cannot take it; the spec is then written without this group
            continue
        kept_groups.append(g)

    captured = []
    original_problem = data_structures.Problem

    def capture_problem(cluster_arg, stages_arg):
        captured.append(list(stages_arg))
        return original_problem(cluster_arg, stages_arg)

    data_structures.Problem = capture_problem
    try:
        asc = streaming.Autoscaler(alloc, pipeline_spec, cluster)
    finally:
        data_structures.Problem = original_problem

    gate = threading.Event()
    try:
        with asc:
            return _run_rounds(spec, names, alloc, asc, pools, gate, kept_groups, captured, lines)
    finally:
        gate.set()


def _run_rounds(spec, names, alloc, asc, pools, gate, kept_groups, captured, lines):
    stage_count = len(spec["stages"])
    lines.append("CASE index=%d idle_apply=%d" % (spec["index"], int(spec["idle_apply"])))
    lines.append("CLUSTER nodes=%d" % len(spec["nodes"]))
    for n in spec["nodes"]:
        lines.append("NODE name=%s cpus=%s used_cpus=0 gpus=%d" % (n["name"], fmt(n["cpus"]), len(n["uuids"])))
        for g, u in enumerate(n["uuids"]):
            lines.append("GPU index=%d uuid=%s used=0" % (g, u))
    lines.append("CONFIG window=%s min_points=%d" % (fmt(spec["window"]), spec["min_points"]))
    lines.append("STAGES %d" % stage_count)
    for i, st in enumerate(spec["stages"]):
        lines.append(
            "STAGE index=%d class=%s batch=%d cpus=%s gpus=%s spmd=%d num_workers=%s workers_per_node=%s over=%s"
            % (
                i,
                st["cls"],
                st["batch"],
                fmt(st["cpus"]),
                fmt(st["gpus"]),
                int(st["spmd"]),
                "-" if st["num_workers"] is None else str(st["num_workers"]),
                "-" if st["wpn"] is None else fmt(st["wpn"]),
                "-" if st["over"] is None else fmt(st["over"]),
            )
        )
    for i, st in enumerate(spec["stages"]):
        lines.append("POOL index=%d slots=%d" % (i, st["slots"]))
    lines.append("GROUPS %d" % len(kept_groups))
    for g in kept_groups:
        lines.append("GROUP id=%s stage=%d allocs=%s" % (g["id"], g["stage"], spec_allocs_text(g)))

    problem_stages = captured[0]
    lines.append("PROBLEM stages=%d" % len(problem_stages))
    for i, stage in enumerate(problem_stages):
        r = stage.rust
        requested = r.requested_num_workers
        over = r.over_provision_factor
        lines.append(
            "PSTAGE index=%d batch=%d requested=%s over=%s shape=%s name=%s"
            % (
                i,
                r.stage_batch_size,
                "-" if requested is None else str(requested),
                "-" if over is None else fmt(over),
                shape_text(r.worker_shape.serialize()),
                r.name,
            )
        )

    lines.append("ROUNDS %d" % len(spec["rounds"]))
    if spec["idle_apply"]:
        _apply(asc, pools, None, lines)

    algorithm = _GatedAlgorithm(asc._algorithm, gate)
    asc._algorithm = algorithm

    for r, rd in enumerate(spec["rounds"]):
        _Clock.now = rd["time"]
        lines.append(
            "ROUND index=%d time=%s mode=%s measure=%d extra_apply=%d"
            % (r, fmt(rd["time"]), rd["mode"], int(rd["measure"]), int(rd["extra_apply"]))
        )
        if rd["measure"]:
            per_pool = []
            for i, tasks in enumerate(rd["meas"]):
                lines.append("MEASURE stage=%d tasks=%d" % (i, len(tasks)))
                metas = []
                for start, end, returns in tasks:
                    lines.append("TASK start=%s end=%s returns=%d" % (fmt(start), fmt(end), returns))
                    metas.append(
                        stage_worker.TaskResultMetadata(
                            timing=stage_worker.TimingInfo(
                                process_start_time_s=start, process_end_time_s=end
                            ),
                            failure_info=None,
                            task_data_info=None,
                            num_returns=returns,
                        )
                    )
                per_pool.append(metas)
            asc.add_measurements(per_pool)

        dones = rd["dones"]
        for i in range(stage_count):
            workers = sorted_groups(alloc.get_workers_in_stage(names[i]))
            lines.append(
                "STATE stage=%d done=%d slots=%d groups=%d"
                % (i, int(dones[i]), pools[i].slots_per_actor, len(workers))
            )
            for w in workers:
                lines.append("GROUP id=%s stage=%d allocs=%s" % (w.id, i, allocs_text(w.allocations)))

        if rd["mode"] == "deferred":
            gate.clear()
        else:
            gate.set()
        asc.start_autoscale_calculation(pools, dones)
        lines.append("START second=0")
        if rd["mode"] == "deferred":
            _apply(asc, pools, algorithm, lines)  # not ready: the gate is still closed
            asc.start_autoscale_calculation(pools, dones)
            lines.append("START second=1")
            gate.set()
            futures.wait([asc._autoscale_future])
            lines.append("FINISH")
        else:
            asc.start_autoscale_calculation(pools, dones)
            lines.append("START second=1")
            futures.wait([asc._autoscale_future])
        _apply(asc, pools, algorithm, lines)

        for pool in pools:  # what ActorPool.update() does with the requests: deletes first, then creates
            for kind, worker in pool.effects:
                if kind == "DELETE":
                    alloc.remove_worker(worker.id)
        for pool in pools:
            for kind, worker in pool.effects:
                if kind == "CREATE":
                    alloc.add_worker(worker)

        if rd["extra_apply"]:
            _apply(asc, pools, None, lines)

    lines.append("END")
    return lines


def _apply(asc, pools, algorithm, lines):
    """One apply_autoscale_result_if_ready() call, with the lines it must produce."""
    future = asc._autoscale_future
    if future is None:
        state = "idle"
    elif future.done():
        state = "applied"
    else:
        state = "pending"
    for pool in pools:
        pool.effects.clear()
    asc.apply_autoscale_result_if_ready(pools)
    if state != "applied":
        lines.append("APPLY result=%s" % state)
        return
    solution = algorithm.last
    lines.append("APPLY result=applied")
    for i, stage_solution in enumerate(solution.stages):
        new_workers = list(stage_solution.new_workers)
        deleted = sorted(stage_solution.deleted_workers, key=lambda w: w.id)
        lines.append(
            "SOLUTION stage=%d slots=%d new=%d deleted=%d"
            % (i, stage_solution.slots_per_worker, len(new_workers), len(deleted))
        )
        for w in new_workers:
            lines.append("NEW id=%s stage=%d allocs=%s" % (w.id, i, allocs_text(w.resources)))
        for w in deleted:
            lines.append("DELETED id=%s stage=%d allocs=%s" % (w.id, i, allocs_text(w.resources)))
    for i, pool in enumerate(pools):
        slots = [v for kind, v in pool.effects if kind == "SET_SLOTS"]
        creates = [w for kind, w in pool.effects if kind == "CREATE"]
        deletes = sorted((w for kind, w in pool.effects if kind == "DELETE"), key=lambda w: w.id)
        for v in slots:
            lines.append("SET_SLOTS pool=%d slots=%d" % (i, v))
        for w in creates:
            lines.append("CREATE pool=%d id=%s allocs=%s" % (i, w.id, allocs_text(w.allocations)))
        for w in deletes:
            lines.append("DELETE pool=%d id=%s allocs=%s" % (i, w.id, allocs_text(w.allocations)))


# ---------------------------------------------------------------------------
# Fixture assembly
# ---------------------------------------------------------------------------

HEADER = [
    "# cosmos-xenna 0.2.0 Autoscaler fixture, generated by tools/fixtures/cosmos_autoscaler/gen_fixture.py.",
    "# Replayed line by line by tests/cosmos_xenna_autoscaler_test.cc.",
    "# Floats are written with %.17g; - means None. One CASE is one Autoscaler with its rounds.",
    "# Canonical order: GROUP lines of a stage are sorted by id; DELETED and DELETE lines are sorted by id.",
]


def build_cases():
    accepted = []
    rejected = 0
    errors = 0
    for index in range(N_CASES):
        for attempt in range(MAX_ATTEMPTS):
            spec = gen_case(index, attempt)
            try:
                first = run_case(spec)
                same = True
                for _ in range(REPEATS - 1):
                    if run_case(spec) != first:
                        same = False
                        break
            except (KeyboardInterrupt, SystemExit):
                raise
            except BaseException as exc:  # upstream raises (pyo3 panics are BaseException); try another draw
                errors += 1
                sys.stderr.write("case %d attempt %d: %s: %s\n" % (index, attempt, type(exc).__name__, exc))
                continue
            if same:
                accepted.append(first)
                break
            rejected += 1
        else:
            raise SystemExit("no stable case for index %d" % index)
    return accepted, rejected, errors


def main(argv):
    if len(argv) > 2:
        sys.stderr.write("usage: gen_fixture.py [output_path]\n")
        return 2
    root = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", ".."))
    out_path = argv[1] if len(argv) == 2 else os.path.join(root, "tests", "fixtures", "cosmos_autoscaler_fixture.txt")

    cases, rejected, errors = build_cases()
    lines = list(HEADER)
    for case_lines in cases:
        lines.extend(case_lines)
    text = "\n".join(lines) + "\n"
    text.encode("ascii")  # the fixture is ASCII only
    with open(out_path, "w", newline="\n") as handle:
        handle.write(text)
    sys.stderr.write(
        "wrote %s: %d cases, %d lines; rejected %d unstable candidates, %d candidates with upstream errors\n"
        % (out_path, len(cases), len(lines), rejected, errors)
    )
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
