#!/usr/bin/env python3
"""Run one segment of a curator pipeline on upstream Cosmos-Xenna.

The C++ driver (curator-ray-api --backend xenna) splits a pipeline at its driver barriers
(ExactDuplicates) and hands each segment to this script. Every stage runs as a Xenna stage whose
actors start one `curator-ray-api stage-worker` process each; the C++ stage does the work and Xenna
does the scheduling, autoscaling, worker placement, retries and ignore_failures handling.

Inputs and outputs are directories of JSONL batch files. Batch files are numbered (000000.jsonl,
...), and that number is the item's sequence number: Xenna does not keep order, so the output is
written back in sequence order.

Usage:
    xenna_runner.py --segment SEGMENT.json --binary PATH --in-dir DIR --out-dir DIR
                    [--ray-address HOST:PORT] [--execution-mode streaming|batch]
                    [--logging-interval S] [--autoscale-interval S] [--ignore-failures]

SEGMENT.json: a list of stages, in order:
    [{"name": "wc", "class": "ScoreFilter", "config": {...}, "cpus": 1.0, "gpus": 0.0,
      "batch_size": 1, "num_workers": 4 | null,
      "stage_spec": {"ignore_failures": true, "reset_workers_on_failure": true,
                     "num_setup_attempts_python": 2, "num_run_attempts_python": 2,
                     "slots_per_actor": 1}}]
"""

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

import ray
from cosmos_xenna.pipelines import v1 as pipelines_v1
from cosmos_xenna.utils.verbosity import VerbosityLevel


class StageWorkerError(RuntimeError):
    """A batch failed inside the C++ stage; Xenna's retry and ignore_failures policy applies."""


class CppStage(pipelines_v1.Stage):
    """Xenna stage that forwards each batch to a curator-ray-api stage-worker process.

    Xenna calls setup() once per actor, so each actor owns one worker process. Items are
    (sequence, jsonl_text) tuples, and process_data returns the same shape.
    """

    def __init__(self, name, class_name, config, binary, cpus, gpus, batch_size, env_vars):
        self._name = name
        self._env_vars = dict(env_vars)
        self._class_name = class_name
        self._config = json.dumps(config)
        self._binary = binary
        self._cpus = cpus
        self._gpus = gpus
        self._batch_size = batch_size
        self._proc = None

    @property
    def stage_batch_size(self) -> int:
        # One item per call: a failed call then drops exactly one sub-batch, as on the Ray backend.
        return 1

    @property
    def env_info(self):
        # Driver-wide env vars plus the stage's own runtime_env.env_vars, set on every actor.
        if not self._env_vars:
            return None
        return pipelines_v1.RuntimeEnv(extra_env_vars=self._env_vars)

    @property
    def required_resources(self) -> pipelines_v1.Resources:
        return pipelines_v1.Resources(cpus=self._cpus, gpus=self._gpus)

    def setup(self, worker_metadata) -> None:  # noqa: ARG002
        self._start()

    def _start(self):
        # Raising here is what makes Xenna's num_setup_attempts_python apply to a failed stage build.
        self._proc = subprocess.Popen(
            [self._binary, "stage-worker", "--class", self._class_name, "--config", self._config],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
            bufsize=1,
        )
        line = self._proc.stdout.readline().rstrip("\n")
        if line != "READY":
            status, _, payload = line.partition(" ")
            message = json.loads(payload) if payload else "stage worker exited during startup"
            self._proc.kill()
            self._proc = None
            raise StageWorkerError(f"{self._name} setup failed: {message}")

    def process_data(self, in_data):
        outputs = []
        for seq, text in in_data:
            # Records go to the worker in groups of batch_size, the way the Ray backend splits a
            # stage's input. Any failing group raises, so Xenna's retry and ignore policy applies.
            lines = [line for line in text.split("\n") if line]
            parts = []
            for start in range(0, len(lines), self._batch_size):
                group = "".join(line + "\n" for line in lines[start:start + self._batch_size])
                parts.append(self._call(group))
            outputs.append((seq, "".join(parts)))
        return outputs

    def _call(self, text):
        if self._proc is None:
            # The previous worker died; this batch fails and the next one starts a fresh worker.
            self._start()
        try:
            self._proc.stdin.write(json.dumps(text) + "\n")
            self._proc.stdin.flush()
            line = self._proc.stdout.readline()
        except (BrokenPipeError, OSError) as error:
            line = ""
            self._proc.kill()
            self._proc = None
            raise StageWorkerError(f"{self._name}: stage worker pipe broke ({error})") from error
        if not line:
            self._proc.wait()
            code = self._proc.returncode
            self._proc = None
            raise StageWorkerError(f"{self._name}: stage worker exited (code {code})")
        status, _, payload = line.rstrip("\n").partition(" ")
        value = json.loads(payload) if payload else ""
        if status == "OK":
            return value
        raise StageWorkerError(f"{self._name} failed: {value}")


def load_segment(path):
    with open(path, encoding="utf-8") as handle:
        return json.load(handle)


def build_stage(spec, binary):
    stage = CppStage(
        name=spec["name"],
        class_name=spec["class"],
        config=spec.get("config", {}),
        binary=binary,
        cpus=float(spec.get("cpus", 1.0)),
        gpus=float(spec.get("gpus", 0.0)),
        batch_size=int(spec.get("batch_size", 1)),
        env_vars=spec.get("env_vars", {}),
    )
    knobs = spec.get("stage_spec", {})
    num_workers = spec.get("num_workers")
    return pipelines_v1.StageSpec(
        stage=stage,
        num_workers=num_workers,
        num_setup_attempts_python=knobs.get("num_setup_attempts_python"),
        num_run_attempts_python=knobs.get("num_run_attempts_python"),
        ignore_failures=knobs.get("ignore_failures"),
        reset_workers_on_failure=knobs.get("reset_workers_on_failure"),
        slots_per_actor=knobs.get("slots_per_actor"),
        worker_max_lifetime_m=knobs.get("worker_max_lifetime_m"),
        worker_restart_interval_m=knobs.get("worker_restart_interval_m"),
        max_setup_failure_percentage=knobs.get("max_setup_failure_percentage"),
    )


def read_inputs(in_dir):
    files = sorted(Path(in_dir).glob("*.jsonl"))
    items = []
    for path in files:
        seq = int(path.stem)
        items.append((seq, path.read_text(encoding="utf-8")))
    return items


def write_outputs(out_dir, outputs):
    Path(out_dir).mkdir(parents=True, exist_ok=True)
    for seq, text in sorted(outputs, key=lambda item: item[0]):
        Path(out_dir, f"{seq:06d}.jsonl").write_text(text, encoding="utf-8")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--segment", required=True)
    parser.add_argument("--binary", required=True)
    parser.add_argument("--in-dir", required=True)
    parser.add_argument("--out-dir", required=True)
    parser.add_argument("--ray-address", default="")
    parser.add_argument("--execution-mode", choices=["streaming", "batch"], default="streaming")
    parser.add_argument("--logging-interval", type=int, default=60)
    parser.add_argument("--autoscale-interval", type=float, default=180.0)
    parser.add_argument("--ignore-failures", action="store_true")
    args = parser.parse_args()

    # Ray workers start in their own working directory, so the binary must be an absolute path.
    args.binary = os.path.abspath(args.binary)
    if not os.access(args.binary, os.X_OK):
        raise SystemExit(f"stage worker binary is not executable: {args.binary}")
    stages = load_segment(args.segment)
    if not stages:
        raise SystemExit("segment has no stages")
    items = read_inputs(args.in_dir)

    init_kwargs = {
        "ignore_reinit_error": True,
        # Keep Ray from overriding CUDA_VISIBLE_DEVICES; Xenna manages accelerator env vars itself.
        "runtime_env": {"env_vars": {"RAY_EXPERIMENTAL_NOSET_CUDA_VISIBLE_DEVICES": "1"}},
    }
    if args.ray_address:
        init_kwargs["address"] = args.ray_address
    ray.init(**init_kwargs)
    try:
        streaming = args.execution_mode == "streaming"
        mode_specific = (
            pipelines_v1.StreamingSpecificSpec(
                autoscale_interval_s=args.autoscale_interval,
                autoscaler_verbosity_level=VerbosityLevel.INFO,
                executor_verbosity_level=VerbosityLevel.INFO,
            )
            if streaming
            else None
        )
        config = pipelines_v1.PipelineConfig(
            execution_mode=pipelines_v1.ExecutionMode.STREAMING if streaming else pipelines_v1.ExecutionMode.BATCH,
            logging_interval_s=args.logging_interval,
            log_worker_allocation_layout=True,
            return_last_stage_outputs=True,
            ignore_failures=args.ignore_failures,
            cpu_allocation_percentage=0.95,
            mode_specific=mode_specific,
            actor_pool_verbosity_level=VerbosityLevel.INFO,
            monitoring_verbosity_level=VerbosityLevel.INFO,
        )
        stage_specs = [build_stage(spec, args.binary) for spec in stages]
        spec = pipelines_v1.PipelineSpec(input_data=items, stages=stage_specs, config=config)
        results = pipelines_v1.run_pipeline(spec)
    finally:
        ray.shutdown()

    outputs = list(results or [])
    write_outputs(args.out_dir, outputs)
    print(f"xenna_runner: {len(items)} batches in, {len(outputs)} out", file=sys.stderr)


if __name__ == "__main__":
    os.environ.setdefault("PYTHONUNBUFFERED", "1")
    main()
