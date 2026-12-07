#!/usr/bin/env python3
"""Run curator-cpp pipelines on Ray: one Ray task per input file.

Ray is used purely as the scheduler: each task shells out to the curator-cpp CLI
for exactly one input file, so per-batch semantics (pandas dtype inference, column
promotion, write rendering) stay identical to a single-machine run over that file.
Strict upstream parity therefore requires the upstream pipeline to read with
files_per_partition=1 (one file per partition = one batch per file).

Usage:
    python3 tools/ray_driver.py \
        --curator-cpp build2/curator-cpp \
        --input-dir /data/in --input-glob '*.jsonl' \
        --output-dir /data/out \
        -- score-filter --filter word-count --min 5 --max 200 --score-field wc_score

Everything after `--` is the curator-cpp pipeline command; the driver injects
`--input <file>` per task and captures stdout into the output directory (mirroring
the input's relative path). Do not pass `--input` in the pipeline command.

Exit code: 0 when every file succeeded; 1 otherwise (failed files are listed on
stderr; outputs of failed files are removed).
"""
import argparse
import enum
import glob
import os
import subprocess
import sys
import typing

if not hasattr(enum, "StrEnum"):  # Python 3.10 hosts running 3.11-targeted stacks
    class StrEnum(str, enum.Enum):
        def __str__(self):
            return str(self.value)

        @staticmethod
        def _generate_next_value_(name, start, count, last_values):
            return name.lower()

    enum.StrEnum = StrEnum
if not hasattr(typing, "Self"):
    typing.Self = typing.TypeVar("Self")

import ray


@ray.remote(num_cpus=1)
def process_file(cpp_path, pipeline_args, input_file, output_file):
    """Run curator-cpp on one file; return (input_file, ok, stderr_tail)."""
    os.makedirs(os.path.dirname(output_file), exist_ok=True)
    cmd = [cpp_path, *pipeline_args, "--input", input_file]
    with open(output_file, "wb") as out:
        proc = subprocess.run(cmd, stdout=out, stderr=subprocess.PIPE)
    if proc.returncode != 0:
        try:
            os.unlink(output_file)
        except OSError:
            pass
    return input_file, proc.returncode == 0, proc.stderr.decode("utf-8", "replace")[-2000:]


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--curator-cpp", required=True, help="path to the curator-cpp binary")
    parser.add_argument("--input-dir", required=True, help="root directory to scan for inputs")
    parser.add_argument("--input-glob", default="*.jsonl", help="glob relative to --input-dir")
    parser.add_argument("--output-dir", required=True, help="output directory (mirrors input layout)")
    parser.add_argument("--ray-address", default=None, help="Ray cluster address (default: local)")
    parser.add_argument("pipeline", nargs=argparse.REMAINDER,
                        help="curator-cpp command after `--`, e.g. score-filter --filter ...")
    args = parser.parse_args()

    pipeline_args = list(args.pipeline)
    if pipeline_args and pipeline_args[0] == "--":
        pipeline_args = pipeline_args[1:]
    if not pipeline_args:
        parser.error("provide the curator-cpp pipeline command after --")
    if "--input" in pipeline_args:
        parser.error("do not pass --input in the pipeline command; the driver injects it per file")
    if not os.path.isfile(args.curator_cpp):
        parser.error(f"curator-cpp binary not found: {args.curator_cpp}")

    inputs = sorted(glob.glob(os.path.join(args.input_dir, "**", args.input_glob), recursive=True))
    if not inputs:
        parser.error(f"no input files matched {args.input_glob!r} under {args.input_dir}")

    # /dev/shm can be tiny on containers; keep the plasma store small and on disk.
    work = os.path.join(args.output_dir, ".ray_driver_plasma")
    os.makedirs(work, exist_ok=True)
    ray.init(address=args.ray_address, include_dashboard=False, ignore_reinit_error=True,
             object_store_memory=200_000_000, _plasma_directory=work)

    futures = []
    for path in inputs:
        rel = os.path.relpath(path, args.input_dir)
        output_file = os.path.join(args.output_dir, rel)
        futures.append(process_file.remote(os.path.abspath(args.curator_cpp), pipeline_args,
                                           path, output_file))
    results = ray.get(futures)
    ray.shutdown()
    try:
        os.rmdir(work)
    except OSError:
        pass

    failures = [(name, err) for name, ok, err in results if not ok]
    for name, err in failures:
        sys.stderr.write(f"FAILED {name}\n{err}\n")
    print(f"processed {len(results) - len(failures)}/{len(results)} files "
          f"-> {args.output_dir}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
