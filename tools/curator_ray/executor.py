"""Ray executor for curator-cpp, mirroring the upstream backends surface.

One Ray task per file partition; each task runs the curator-cpp CLI over all the
partition's files in a single invocation, so one partition == one batch, exactly
like upstream JsonlReaderStage over a FileGroupTask. The executor-config merge and
the env-var-override warning replicate backends/utils.py (same messages as the C++
port; kept in Python because the merge happens at the driver, before tasks launch).
"""
import copy
import json
import os
import subprocess
import sys

import ray

from .partitioning import partition_files


class ExecutionError(RuntimeError):
    """Raised when one or more partitions fail; carries per-partition stderr tails."""


def merge_executor_configs(base_config, override_config):
    """Deep merge mirroring backends/utils.py merge_executor_configs."""
    if base_config is None and override_config is None:
        return {}
    if base_config is None:
        return copy.deepcopy(override_config)
    if override_config is None:
        return copy.deepcopy(base_config)
    merged = copy.deepcopy(base_config)
    for key, value in override_config.items():
        if key in merged and isinstance(merged[key], dict) and isinstance(value, dict):
            merged[key] = merge_executor_configs(merged[key], value)
        else:
            merged[key] = copy.deepcopy(value)
    return merged


def warn_on_env_var_override(existing_config, merged_config):
    """The overridden env_vars warning text, or None (backends/utils.py)."""
    existing = (existing_config or {}).get("runtime_env", {}).get("env_vars", {})
    merged = (merged_config or {}).get("runtime_env", {}).get("env_vars", {})
    if not existing or not merged:
        return None
    overridden = sorted(key for key in existing.keys() & merged.keys()
                        if existing[key] != merged[key])
    if not overridden:
        return None
    return ("Merged executor configuration overrides env_vars "
            f"{overridden} from the supplied executor. Update the executor "
            "configuration before running if this is unintended.")


def _count_lines(path):
    count = 0
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            count += chunk.count(b"\n")
    return count


@ray.remote(num_cpus=1)
def _run_partition(cpp_path, pipeline_args, partition, output_file, env_vars, verbose):
    env = dict(os.environ)
    env.update(env_vars or {})
    os.makedirs(os.path.dirname(output_file), exist_ok=True)
    cmd = [cpp_path, *pipeline_args]
    for path in partition:
        cmd += ["--input", path]
    rows_in = sum(_count_lines(path) for path in partition) if verbose else 0
    with open(output_file, "wb") as out:
        proc = subprocess.run(cmd, stdout=out, stderr=subprocess.PIPE, env=env)
    if proc.returncode != 0:
        try:
            os.unlink(output_file)
        except OSError:
            pass
        return partition, False, proc.stderr.decode("utf-8", "replace")[-2000:], rows_in, 0
    rows_out = _count_lines(output_file) if verbose else 0
    return partition, True, "", rows_in, rows_out


class CuratorCppRayExecutor:
    """Fan a curator-cpp pipeline over Ray, one task per file partition.

    Parameters mirror the upstream executor/config surface:
      cpp_path: path to the curator-cpp binary.
      pipeline_args: curator-cpp command without --input, e.g.
          ["score-filter", "--filter", "word-count", "--min", "5", "--score-field", "wc"].
      files_per_partition / blocksize: upstream FilePartitioningStage semantics;
          default is one file per partition.
      executor_config / existing_config: backends/utils.py-style config dicts; merged
          deep, and env_vars overrides produce the upstream warning on stderr.
      env_vars: shorthand for executor_config["runtime_env"]["env_vars"].
      ray_address: None for a local cluster, or e.g. "auto" for an existing one.
      verbose: per-partition input/retained row counts (upstream Filter logging style).
    """

    def __init__(self, cpp_path, pipeline_args, files_per_partition=None, blocksize=None,
                 executor_config=None, existing_config=None, env_vars=None,
                 ray_address=None, verbose=False):
        if files_per_partition is not None and blocksize is not None:
            raise ValueError("Both 'files_per_partition' and 'blocksize' were specified, "
                             "but only one is allowed")
        if "--input" in pipeline_args:
            raise ValueError("do not pass --input in pipeline_args; the executor injects "
                             "the partition's files per task")
        if not os.path.isfile(cpp_path):
            raise ValueError(f"curator-cpp binary not found: {cpp_path}")
        self.cpp_path = os.path.abspath(cpp_path)
        self.pipeline_args = list(pipeline_args)
        self.files_per_partition = files_per_partition
        self.blocksize = blocksize
        self.ray_address = ray_address
        self.verbose = verbose
        self.executor_config = executor_config
        self.existing_config = existing_config
        self.env_vars = env_vars

    def _merged_env_vars(self):
        config = merge_executor_configs(self.existing_config, self.executor_config)
        env_vars = dict(config.get("runtime_env", {}).get("env_vars", {}) or {})
        if self.env_vars:
            env_vars.update(self.env_vars)
        warning = warn_on_env_var_override(self.existing_config, config)
        if warning:
            print(f"curator_ray: {warning}", file=sys.stderr)
        return env_vars

    def run(self, input_dir, output_dir):
        partitions = partition_files(input_dir, self.files_per_partition, self.blocksize)
        if not partitions:
            raise ValueError(f"no input files found under {input_dir}")
        os.makedirs(output_dir, exist_ok=True)

        if self.ray_address or os.environ.get("RAY_ADDRESS"):
            # Joining an existing cluster (e.g. inside a Ray job): the store is
            # already up; extra store options are rejected in this mode.
            ray.init(address=self.ray_address or "auto", include_dashboard=False,
                     ignore_reinit_error=True)
            plasma_dir = None
        else:
            # /dev/shm can be tiny on containers: keep the plasma store small and
            # on disk.
            plasma_dir = os.path.join(output_dir, ".curator_ray_plasma")
            os.makedirs(plasma_dir, exist_ok=True)
            ray.init(include_dashboard=False, ignore_reinit_error=True,
                     object_store_memory=200_000_000, _plasma_directory=plasma_dir)

        env_vars = self._merged_env_vars()
        futures = []
        for index, partition in enumerate(partitions):
            output_file = os.path.join(output_dir, f"part-{index:05d}.jsonl")
            futures.append(_run_partition.remote(self.cpp_path, self.pipeline_args, partition,
                                                 output_file, env_vars, self.verbose))
        results = ray.get(futures)
        ray.shutdown()
        if plasma_dir is not None:
            try:
                os.rmdir(plasma_dir)
            except OSError:
                pass

        failures = [(partition, err) for partition, ok, err, _, _ in results if not ok]
        for partition, err in failures:
            sys.stderr.write(f"FAILED {partition}\n{err}\n")
        for partition, ok, _, rows_in, rows_out in results:
            if ok and self.verbose:
                print(f"curator_ray: {partition}: input rows {rows_in}, retained {rows_out}")
        summary = {"partitions": len(partitions), "failed": len(failures),
                   "output_dir": output_dir}
        if failures:
            raise ExecutionError(f"{len(failures)}/{len(partitions)} partitions failed")
        return summary


def load_config(path):
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)
