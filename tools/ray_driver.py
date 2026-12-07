#!/usr/bin/env python3
"""Run curator-cpp pipelines on Ray: one Ray task per input file.

Thin wrapper over the curator_ray package with files_per_partition=1 (one file
per batch — the strict-upstream-parity configuration). For grouping options
(files_per_partition / blocksize) and executor configs, use `python3 -m
curator_ray` (see tools/curator_ray/__main__.py).

Usage:
    python3 tools/ray_driver.py \
        --curator-cpp build2/curator-cpp \
        --input-dir /data/in --input-glob '*.jsonl' --output-dir /data/out \
        -- score-filter --filter word-count --min 5 --max 200 --score-field wc_score

Everything after `--` is the curator-cpp pipeline command; the driver injects
`--input <file>` per task and captures stdout into the output directory (mirroring
the input's relative path). Do not pass `--input` in the pipeline command.

Exit code: 0 when every file succeeded; 1 otherwise.
"""
import argparse
import enum
import glob
import os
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

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from curator_ray.executor import CuratorCppRayExecutor, ExecutionError  # noqa: E402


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

    executor = CuratorCppRayExecutor(
        cpp_path=args.curator_cpp,
        pipeline_args=pipeline_args,
        files_per_partition=1,
        ray_address=args.ray_address,
    )
    # Per-file outputs mirroring the input layout: one partition == one file here,
    # so rename part-NNNNN.jsonl back to the input's relative path.
    try:
        executor.run(args.input_dir, args.output_dir)
    except ExecutionError as error:
        sys.exit(str(error))
    import shutil
    for index, path in enumerate(inputs):
        rel = os.path.relpath(path, args.input_dir)
        generated = os.path.join(args.output_dir, f"part-{index:05d}.jsonl")
        target = os.path.join(args.output_dir, rel)
        if generated != target:
            os.makedirs(os.path.dirname(target), exist_ok=True)
            os.replace(generated, target)
    print(f"processed {len(inputs)} files -> {args.output_dir}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
