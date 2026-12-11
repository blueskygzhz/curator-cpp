#!/usr/bin/env python3
"""Acceptance gates for the remaining cosmos-xenna execution-layer work.

Each gate is one verifiable acceptance criterion. A gate returns PASS, FAIL, or OPEN. OPEN means the
criterion is known to be unmet and is tracked as remaining work (it is reported, not hidden). The
process exits non-zero only when a gate that is expected to pass fails.

Usage:
    check.py                      run the fast gates (build, ctest, fixtures, purity)
    check.py --parity             also run the Python parity suites (slow, needs python3 + pandas)
    check.py --cluster HOST:PORT  also run the live Ray gates
    check.py --only NAME          run one gate
    check.py --json OUT           write the results as JSON

This file is a development tool. It is not part of the build or the runtime.
"""

import ast
import argparse
import json
import os
import pathlib
import re
import subprocess
import sys
import tempfile
import time

ROOT = pathlib.Path(__file__).resolve().parents[2]
BUILD = ROOT / "build2"
RAYAPI = ROOT / "build-rayapi"
UPSTREAM = pathlib.Path("/data/workspace/QQMail/Curator")
PY = sys.executable
DASHBOARD = os.environ.get("CURATOR_DASHBOARD", "http://127.0.0.1:8265")


def run(cmd, cwd=ROOT, env=None, timeout=1800):
    proc = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True, timeout=timeout, env=env)
    return proc.returncode, proc.stdout + proc.stderr


GATES = []


def gate(name, description, optional=None):
    def deco(fn):
        GATES.append({"name": name, "description": description, "fn": fn, "optional": optional})
        return fn
    return deco


@gate("build.core", "build2 configures and builds with no errors")
def build_core():
    code, out = run(["cmake", "-S", ".", "-B", "build2"])
    if code:
        return "FAIL", out[-400:]
    code, out = run(["cmake", "--build", "build2", "-j4"])
    errors = [l for l in out.splitlines() if " error" in l]
    return ("PASS", "") if code == 0 and not errors else ("FAIL", "\n".join(errors[:5]) or out[-400:])


@gate("ctest.core", "all tests in build2 pass")
def ctest_core():
    code, out = run(["ctest", "--test-dir", "build2"])
    m = re.search(r"(\d+)% tests passed, (\d+) tests failed out of (\d+)", out)
    if code == 0 and m and m.group(2) == "0":
        return "PASS", f"{m.group(3)} tests"
    return "FAIL", out[-400:]


@gate("build.rayapi", "build-rayapi (Ray driver) builds and its tests pass")
def build_rayapi():
    code, out = run(["cmake", "-S", "src/ray_api", "-B", "build-rayapi"])
    code2, out2 = run(["cmake", "--build", "build-rayapi", "-j4"])
    if code2:
        return "FAIL", out2[-400:]
    code3, out3 = run(["ctest", "--test-dir", "build-rayapi"])
    return ("PASS", "") if code3 == 0 else ("FAIL", out3[-300:])


def fixture_gate(name, generator, target, to_stdout=False):
    """Regenerate a fixture and compare it with the committed file.

    Some generators write the fixture to a path argument, others to stdout; to_stdout selects the latter.
    """
    def check():
        gen = ROOT / generator
        tmp = pathlib.Path(tempfile.mkdtemp()) / "fixture.txt"
        if to_stdout:
            proc = subprocess.run([PY, str(gen)], cwd=ROOT, capture_output=True, timeout=1800)
            if proc.returncode:
                return "FAIL", proc.stderr.decode(errors="replace")[-300:]
            data = proc.stdout
        else:
            code, out = run([PY, str(gen), str(tmp)])
            if code:
                return "FAIL", out[-300:]
            data = tmp.read_bytes()
        committed = (ROOT / target).read_bytes()
        return ("PASS", "byte-identical") if data == committed else ("FAIL", "fixture differs")
    return check


GATES.append({"name": "fixture.queue", "description": "streaming Queue fixture reproduces byte-for-byte",
              "fn": fixture_gate("fixture.queue", "tools/fixtures/cosmos_queue/gen_fixture.py",
                                 "tests/fixtures/cosmos_queue_fixture.txt", to_stdout=True), "optional": None})
GATES.append({"name": "fixture.autoscaler", "description": "autoscaler glue fixture reproduces byte-for-byte",
              "fn": fixture_gate("fixture.autoscaler", "tools/fixtures/cosmos_autoscaler/gen_fixture.py",
                                 "tests/fixtures/cosmos_autoscaler_fixture.txt"), "optional": None})


# Runtime purity: C++ code that runs in the product must not call Python or Rust.
PYTHON_CALL = re.compile(r"(std::system|popen|execv[pe]?|posix_spawn)\s*\(|python3|cosmos_xenna\.")


GATES.append({"name": "fixture.actor_pool", "description": "ActorPool scheduling fixture reproduces byte-for-byte",
              "fn": fixture_gate("fixture.actor_pool", "tools/fixtures/cosmos_actor_pool/gen_fixture.py",
                                 "tests/fixtures/cosmos_actor_pool_fixture.txt", to_stdout=True), "optional": None})


GATES.append({"name": "fixture.spmd", "description": "ActorPool SPMD fixture (ranks, rendezvous ports, one actor per GPU, env vars) reproduces byte-for-byte",
              "fn": fixture_gate("fixture.spmd", "tools/fixtures/cosmos_spmd/gen_fixture.py",
                                 "tests/fixtures/cosmos_spmd_fixture.txt", to_stdout=True), "optional": None})


GATES.append({"name": "fixture.pipeline_loop", "description": "streaming run_pipeline loop fixture reproduces byte-for-byte",
              "fn": fixture_gate("fixture.pipeline_loop", "tools/fixtures/cosmos_pipeline_loop/gen_fixture.py",
                                 "tests/fixtures/cosmos_pipeline_loop_fixture.txt", to_stdout=True), "optional": None})


GATES.append({"name": "fixture.batch", "description": "batch run_pipeline fixture reproduces byte-for-byte",
              "fn": fixture_gate("fixture.batch", "tools/fixtures/cosmos_batch/gen_fixture.py",
                                 "tests/fixtures/cosmos_batch_fixture.txt", to_stdout=True), "optional": None})


GATES.append({"name": "fixture.stages", "description": "AddId/JsonlReader/Filter upstream fixture reproduces byte-for-byte",
              "fn": fixture_gate("fixture.stages", "tools/fixtures/cosmos_stages/gen_fixture.py",
                                 "tests/fixtures/cosmos_stages_fixture.txt", to_stdout=True), "optional": None})

GATES.append({"name": "fixture.serving", "description": "upstream SERVING run_pipeline fixture (scripted source and sink) reproduces byte-for-byte",
              "fn": fixture_gate("fixture.serving", "tools/fixtures/cosmos_serving/gen_fixture.py",
                                 "tests/fixtures/cosmos_serving_fixture.txt", to_stdout=True), "optional": None})


@gate("actor_pool.pending", "5.3c: pending/node-setup state machine is ported (num_actors, add_actor_to_create)")
def actor_pool_pending():
    text = (ROOT / "include/curator/third_party/cosmos_xenna/ray_utils/actor_pool.h").read_text(encoding="utf-8")
    needed = ["num_actors", "add_actor_to_create", "delete_worker_groups", "num_pending_actors"]
    missing = [n for n in needed if n not in text]
    return ("PASS", "") if not missing else ("OPEN", "missing: " + ", ".join(missing))


@gate("purity.cosmos", "third-party cosmos_xenna C++ has no runtime Python/Rust invocation")
def purity_cosmos():
    hits = []
    for path in list((ROOT / "src/third_party/cosmos_xenna").rglob("*.cc")) + \
            list((ROOT / "include/curator/third_party/cosmos_xenna").rglob("*.h")):
        for n, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            code = line.split("//")[0]
            if PYTHON_CALL.search(code):
                hits.append(f"{path.relative_to(ROOT)}:{n}")
    return ("PASS", "") if not hits else ("FAIL", "; ".join(hits[:5]))


@gate("purity.backends", "the Ray/Xenna backend path runs without a Python subprocess",
      optional=None)
def purity_backends():
    hits = []
    for rel in ["src/backends", "src/ray_api", "src/ray_job.cc"]:
        base = ROOT / rel
        files = [base] if base.is_file() else list(base.rglob("*.cc")) + list(base.rglob("*.h"))
        for path in files:
            for n, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
                if "python3" in line.split("//")[0] or "xenna_runner" in line.split("//")[0]:
                    hits.append(f"{path.relative_to(ROOT)}:{n}")
    if not hits:
        return "PASS", ""
    return "OPEN", "remaining: " + "; ".join(hits[:4])


@gate("align.filters", "every upstream DocumentFilter computes or is explicitly rejected (no silent gap)")
def align_filters():
    code, out = run([PY, "tools/alignment/check_filters.py", str(BUILD / "curator-cpp"),
                     str(UPSTREAM / "nemo_curator/stages/text/filters")])
    m = re.search(r"summary: (\{.*\}) of (\d+)", out)
    if code or not m:
        return "FAIL", out[-300:]
    counts = ast.literal_eval(m.group(1))  # a dict literal printed by check_filters.py
    silent = counts.get("error", 0)
    return ("PASS", m.group(0)) if silent == 0 else ("FAIL", m.group(0))


@gate("parity.filters", "score-filter parity suite against upstream Python passes", optional="parity")
def parity_filters():
    code, out = run([PY, "tests/score_filter_parity.py", str(BUILD / "curator-cpp"),
                     str(BUILD / "curator-score-filter-tests")], timeout=3600)
    return ("PASS", "") if code == 0 else ("FAIL", out[-300:])


# Live gates: run against the Ray cluster given by --cluster. They compare Ray output with the CLI.
@gate("cluster.modify", "Ray Modify pipeline output equals CLI modify output", optional="cluster")
def cluster_modify():
    return cluster_compare("modify")


def actor_death_gate(policy):
    """A stage actor is SIGKILLed mid-file on the default (loop) executor; see tools/acceptance/recovery_loop.py."""
    def check():
        host = os.environ.get("CURATOR_CLUSTER")
        if not host:
            return "FAIL", "set --cluster HOST:PORT"
        # A kill that lands after the driver already finished is not evidence (recovery_loop.py marks it invalid).
        # Retry such runs; only a valid run decides the gate.
        last = ("FAIL", "no valid run")
        for attempt in range(1, 4):
            code, out = run([PY, "tools/acceptance/recovery_loop.py", str(BUILD / "curator-cpp"),
                             str(RAYAPI / "curator-ray-api"), host, "--actor-death", policy], timeout=1500)
            summary = [l for l in out.splitlines() if l.startswith("policy=")]
            failed = [l for l in out.splitlines() if l.startswith("FAIL ")]
            invalid = "invalid_run=1" in out
            if invalid:
                last = ("FAIL", f"attempt {attempt}: kill after the driver finished (not evidence), retrying")
                continue
            if code == 0:
                return "PASS", f"attempt {attempt}: " + (summary[-1] if summary else "")
            return "FAIL", ("; ".join(failed) + " | " + (summary[-1] if summary else out[-200:]))
        return last
    return check


GATES.append({"name": "cluster.actor_death.fail",
              "description": "default (upstream) policy: a stage actor killed mid-call fails the run (exit != 0, no hang), "
                             "names the stage and the actor, writes no output",
              "fn": actor_death_gate("fail"), "optional": "cluster"})
GATES.append({"name": "cluster.actor_death.retry",
              "description": "non-upstream --actor-death retry: a stage actor killed mid-call is resubmitted; the run exits 0 "
                             "and its output is byte-identical to the CLI",
              "fn": actor_death_gate("retry"), "optional": "cluster"})


@gate("cluster.job", "curator-ray job (C++ entrypoint, fpp=1, local and upload modes) matches the CLI per partition",
      optional="cluster")
def cluster_job():
    host = os.environ.get("CURATOR_CLUSTER")
    if not host:
        return "FAIL", "set --cluster HOST:PORT"
    # The input is generated here, not read from a scratch directory, so the gate is reproducible on any host.
    # Each file has short rows (word-count 1 or 2) so the filter drops some records; the comparison then tests work.
    inp = pathlib.Path(tempfile.mkdtemp()) / "in"
    inp.mkdir()
    for i in range(4):
        rows = []
        for r in range(3000):
            text = "ab" if r % 3 == 0 else f"see https://example.com/f{i}r{r} for item {r}, it's fine\nnext {r}"
            rows.append(json.dumps({"id": f"{i}-{r}", "text": text}))
        (inp / f"part-0{i}.jsonl").write_text("\n".join(rows) + "\n")
    cmd_tail = ["--", "score-filter", "--filter", "word-count", "--min", "2", "--score-field", "wc",
                "--output-field", "id", "--output-field", "text", "--output-field", "wc"]
    for mode in ("local", "upload"):
        out = pathlib.Path(tempfile.mkdtemp()) / "out"
        args = [str(BUILD / "curator-ray"), "--dashboard", "http://127.0.0.1:8265", "--mode", mode,
                "--ray-exec", str(RAYAPI / "curator-ray-exec"), "--input-dir", str(inp),
                "--output-dir", str(out), "--files-per-partition", "1",
                "--curator-cpp", str(BUILD / "curator-cpp")] + cmd_tail
        env = dict(os.environ, RAY_AUTH_MODE="token",
                   RAY_AUTH_TOKEN=pathlib.Path.home().joinpath(".ray/auth_token").read_text().strip())
        code, text = run(args, env=env, timeout=1200)
        if code:
            return "FAIL", f"{mode}: exit {code}: {text[-200:]}"
        for i in range(4):
            ref = pathlib.Path(tempfile.mkdtemp()) / "ref.jsonl"
            cli = subprocess.run([str(BUILD / "curator-cpp")] + cmd_tail[1:] + ["--input", str(inp / f"part-0{i}.jsonl")],
                                 capture_output=True)
            got = (out / f"part-0000{i}.jsonl").read_bytes() if (out / f"part-0000{i}.jsonl").exists() else b""
            if got != cli.stdout:
                return "FAIL", f"{mode}: partition {i} differs from CLI"
    return "PASS", "local and upload: 4/4 partitions byte-identical"


@gate("gpu.loop", "GPU stages run on the loop executor, verified on GPU hardware (OPEN without a GPU)")
def gpu_loop():
    present = subprocess.run(["sh", "-c", "command -v nvidia-smi >/dev/null && nvidia-smi -L"],
                             capture_output=True, text=True)
    if not present.stdout.strip():
        return "OPEN", ("no GPU on this host (nvidia-smi absent); GPU stages run only on real Ray nodes "
                         "(a virtual topology is refused, exit 2), and no GPU run has been verified")
    return "OPEN", "GPU present; the loop GPU run on real nodes is not yet verified"


@gate("cluster.wide", "Ray two-stage pipeline with 15+15 workers matches the CLI reference", optional="cluster")
def cluster_wide():
    return cluster_compare("wide")


@gate("cluster.serving", "serving directory queue: two input batches (the second after the first completes) give the CLI bytes",
      optional="cluster")
def cluster_serving():
    host = os.environ.get("CURATOR_CLUSTER")
    if not host:
        return "FAIL", "set --cluster HOST:PORT"
    return serving_compare(host)


def _deliver(directory, files):
    """Writes each input under a temporary name and renames it into place, as a producer must (directory_queue.h)."""
    for name, rows in files.items():
        temporary = directory / ("." + name + ".part")
        temporary.write_text("\n".join(json.dumps(r) for r in rows) + "\n")
        os.replace(temporary, directory / name)


def _wait_for(paths, proc, timeout_s):
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        if all(p.exists() for p in paths):
            return True
        if proc.poll() is not None:
            return False
        time.sleep(0.5)
    return False


def serving_compare(host, timeout_s=900):
    env = dict(os.environ, RAY_AUTH_MODE="token",
               RAY_AUTH_TOKEN=pathlib.Path.home().joinpath(".ray/auth_token").read_text().strip())
    work = pathlib.Path(tempfile.mkdtemp())
    queue = work / "queue"
    results = work / "results"
    queue.mkdir()

    def rows(start, count):
        return [{"id": i, "text": f"see https://example.com/p{i} for item {i}, it's fine\nnext line {i}"}
                for i in range(start, start + count)]

    first = {"a-000.jsonl": rows(0, 60), "a-001.jsonl": rows(60, 60)}
    second = {"b-000.jsonl": rows(120, 60)}
    pipeline = {"stages": [{"name": "urls", "class": "Modify", "config": {"modifiers": [
        {"name": "url-remover"}, {"name": "newline-normalizer"}]}}],
        "output": {"fields": ["id", "text"]}}
    pfile = work / "pipe.json"
    pfile.write_text(json.dumps(pipeline))
    log_path = work / "driver.log"
    with open(log_path, "w") as log:
        proc = subprocess.Popen([str(RAYAPI / "curator-ray-api"), "--ray-address", host, "--dashboard", DASHBOARD,
                                 "--execution-mode", "serving", "--input-dir", str(queue),
                                 "--output-dir", str(results), "--pipeline", str(pfile)],
                                env=env, stdout=log, stderr=subprocess.STDOUT)
        try:
            _deliver(queue, first)
            if not _wait_for([results / n for n in first], proc, timeout_s):
                proc.kill()
                return "FAIL", "first batch did not finish: " + log_path.read_text()[-200:]
            _deliver(queue, second)  # the second batch arrives after the first one has been answered
            if not _wait_for([results / n for n in second], proc, timeout_s):
                proc.kill()
                return "FAIL", "second batch did not finish: " + log_path.read_text()[-200:]
            (queue / "STOP").write_text("")  # the termination item: the run ends after it
            try:
                code = proc.wait(timeout=timeout_s)
            except subprocess.TimeoutExpired:
                proc.kill()
                return "FAIL", "the serving run did not end after STOP"
        finally:
            if proc.poll() is None:
                proc.kill()
    if code:
        return "FAIL", "curator-ray-api exit %d: %s" % (code, log_path.read_text()[-200:])
    inputs = {**first, **second}
    names = sorted(inputs)
    if sorted(p.name for p in results.glob("*.jsonl")) != names:
        return "FAIL", "result files are not one per input"
    if any(results.glob(".*")):
        return "FAIL", "temporary result files were left behind"
    ray_bytes = b"".join((results / n).read_bytes() for n in names)
    if not ray_bytes:
        return "FAIL", "no records were written"  # an empty match would pass the comparison below
    all_inputs = work / "all.jsonl"
    all_inputs.write_bytes(b"".join((queue / n).read_bytes() for n in names))
    cli = subprocess.run([str(BUILD / "curator-cpp"), "modify", "--modifier", "url-remover", "--modifier",
                          "newline-normalizer", "--input", str(all_inputs), "--output-field", "id",
                          "--output-field", "text"], capture_output=True)
    if cli.returncode:
        return "FAIL", "CLI reference failed: %s" % cli.stderr.decode(errors="replace")[-200:]
    if ray_bytes != cli.stdout:
        return "FAIL", "result bytes differ from the CLI (%d vs %d bytes)" % (len(ray_bytes), len(cli.stdout))
    return "PASS", "exit 0; %d inputs in 2 batches, %d bytes identical to the CLI over all inputs" % (
        len(names), len(ray_bytes))


@gate("cluster.stages", "Ray pipeline JsonlReader -> AddId -> Filter matches the CLI stage chain byte for byte",
      optional="cluster")
def cluster_stages():
    return cluster_compare("stages")


def cluster_compare(kind):
    host = os.environ.get("CURATOR_CLUSTER")
    if not host:
        return "FAIL", "set --cluster HOST:PORT"
    env = dict(os.environ, RAY_AUTH_MODE="token",
               RAY_AUTH_TOKEN=pathlib.Path.home().joinpath(".ray/auth_token").read_text().strip())
    work = pathlib.Path(tempfile.mkdtemp())
    inp = work / "in"
    inp.mkdir()
    # Every third row is short (8 chars, 3 words): it passes word-count and is dropped by min_length 15,
    # so the two-stage chain really drops records and a wrong chain cannot match the reference.
    rows = [{"id": i, "text": "ab cd ef" if (kind == "wide" and i % 3 == 0)
             else f"see https://example.com/p{i} for item {i}, it's fine\nnext line {i}"} for i in range(120)]
    if kind == "stages":
        # The Filter reads an existing score column: wc counts words, mw is a number kept on every record.
        rows = [{"id": i, "text": row["text"], "wc": (i % 7) + 1, "mw": round(1.0 + (i % 9) * 0.5, 2)}
                for i, row in enumerate(rows)]
    (inp / "part-0.jsonl").write_text("\n".join(json.dumps(r) for r in rows) + "\n")
    if kind == "modify":
        pipeline = {"stages": [{"name": "urls", "class": "Modify", "config": {"modifiers": [
            {"name": "url-remover"}, {"name": "newline-normalizer"}]}}],
            "output": {"fields": ["id", "text"]}}
        cli_cmd = [str(BUILD / "curator-cpp"), "modify", "--modifier", "url-remover",
                   "--modifier", "newline-normalizer", "--input", str(inp / "part-0.jsonl"),
                   "--output-field", "id", "--output-field", "text"]
    elif kind == "stages":
        # JsonlReader (projection), AddId (barrier ids over the whole input) and Filter (word-count on the
        # score column). The CLI reference is the same three stages run in-process, one after another.
        pipeline = {"stages": [
            {"name": "reader", "class": "JsonlReader", "config": {"fields": ["id", "text", "wc", "mw"]}},
            {"name": "addid", "class": "AddId", "config": {"id_field": "uid", "id_prefix": "run"}},
            {"name": "filt", "class": "Filter", "config": {"filter_fn": {"filter": "word-count", "min": "2",
                                                                         "max": "6"}, "filter_field": "wc"}}],
            "output": {"fields": ["id", "text", "wc", "mw", "uid"]}}
        cli_cmd = "stage-chain"
    else:
        # 15+15 fits the 32-CPU single-node cluster (30 usable); 20+20 would be rejected by the resource check.
        pipeline = {"stages": [
            {"name": "wc", "class": "ScoreFilter", "config": {"filters": [
                {"filter": "word-count", "min": 2, "score_field": "wc"}], "num_workers": 15}},
            {"name": "len", "class": "TextLengthFilter", "config": {"min_length": 15, "num_workers": 15}}],
            "output": {"fields": ["id", "text", "wc"]}}
        cli_cmd = "two-step"  # score-filter, then the length filter on its output (see below)
    pfile = work / "pipe.json"
    pfile.write_text(json.dumps(pipeline))
    out_dir = work / "ray"
    # No --executor flag: these gates test the default executor (loop). The dashboard is passed explicitly
    # because the single-node head binds it to 127.0.0.1 only.
    code, out = run([str(RAYAPI / "curator-ray-api"), "--ray-address", host, "--dashboard", DASHBOARD,
                     "--input-dir", str(inp), "--output-dir", str(out_dir), "--pipeline", str(pfile),
                     "--files-per-partition", "1"],
                    env=env, timeout=1200)
    if code:
        return "FAIL", "ray exit %d: %s" % (code, out[-200:])
    ray_rows = [json.loads(l) for l in (out_dir / "part-00000.jsonl").read_text().splitlines() if l.strip()]
    if isinstance(cli_cmd, list):  # modify: one CLI command is the whole reference
        _, cli_out = run(cli_cmd)
        cli_rows = [json.loads(l) for l in cli_out.splitlines() if l.strip()]
        return ("PASS", f"{len(ray_rows)} records identical to CLI") if cli_rows == ray_rows \
            else ("FAIL", "content differs from CLI")
    if cli_cmd == "stage-chain":
        stage_args = [
            ("JsonlReader", {"fields": ["id", "text", "wc", "mw"]}),
            ("AddId", {"id_field": "uid", "id_prefix": "run"}),
            ("Filter", {"filter_fn": {"filter": "word-count", "min": "2", "max": "6"}, "filter_field": "wc"}),
        ]
        data = (inp / "part-0.jsonl").read_text(encoding="utf-8")
        for class_name, config in stage_args:
            step = subprocess.run([str(BUILD / "curator-cpp"), "stage", "--class", class_name,
                                   "--config", json.dumps(config)],
                                  input=data, capture_output=True, text=True, encoding="utf-8")
            if step.returncode:
                return "FAIL", f"CLI reference {class_name} failed: {step.stderr[-200:]}"
            data = step.stdout
        out_path = work / "ray" / "part-00000.jsonl"
        if out_path.read_text(encoding="utf-8") != data:
            return "FAIL", "content differs from the CLI stage chain"
        return ("PASS", f"{len(ray_rows)} records identical to the CLI stage chain") if ray_rows else ("FAIL", "no records")
    if cli_cmd == "two-step":
        step1 = subprocess.run([str(BUILD / "curator-cpp"), "score-filter", "--filter", "word-count", "--min", "2",
                                "--score-field", "wc", "--input", str(inp / "part-0.jsonl"),
                                "--output-field", "id", "--output-field", "text", "--output-field", "wc"],
                               capture_output=True, text=True)
        step2 = subprocess.run([str(BUILD / "curator-cpp"), "--min-length", "15"], input=step1.stdout,
                               capture_output=True, text=True)
        if step1.returncode or step2.returncode:
            return "FAIL", "CLI reference failed"
        cli_rows = [json.loads(l) for l in step2.stdout.splitlines() if l.strip()]
        dropped = len(rows) - len(cli_rows)
        if dropped <= 0:
            return "FAIL", "reference dropped nothing; the gate would not test the chain"
        return ("PASS", f"{len(ray_rows)} records, {dropped} dropped by the chain") \
            if cli_rows == ray_rows else ("FAIL", "content differs")
    return ("PASS", f"{len(ray_rows)} records ran") if ray_rows else ("FAIL", "no records")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--parity", action="store_true")
    parser.add_argument("--cluster", default="")
    parser.add_argument("--only", default="")
    parser.add_argument("--json", default="")
    args = parser.parse_args()
    if args.cluster:
        os.environ["CURATOR_CLUSTER"] = args.cluster
    results = []
    for g in GATES:
        if args.only and g["name"] != args.only:
            continue
        if g["optional"] == "parity" and not args.parity and not args.only:
            continue
        if g["optional"] == "cluster" and not args.cluster and not args.only:
            continue
        try:
            status, detail = g["fn"]()
        except Exception as exc:  # a gate must never crash the run silently
            status, detail = "FAIL", f"exception: {exc}"
        results.append({"gate": g["name"], "status": status, "detail": detail,
                        "description": g["description"]})
        print(f"[{status:<4}] {g['name']:<20} {g['description']}" + (f"  ({detail})" if detail else ""))
    counts = {s: sum(1 for r in results if r["status"] == s) for s in ("PASS", "FAIL", "OPEN")}
    print("\nsummary:", counts)
    if args.json:
        pathlib.Path(args.json).write_text(json.dumps(results, indent=2, ensure_ascii=False), encoding="utf-8")
    return 1 if counts["FAIL"] else 0


if __name__ == "__main__":
    sys.exit(main())
