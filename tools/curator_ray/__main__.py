"""CLI for the curator_ray executor.

    python3 -m curator_ray \
        --curator-cpp build2/curator-cpp \
        --input-dir /data/in --output-dir /data/out \
        --files-per-partition 8 \
        --executor-config executor.json \
        --ray-address auto \
        -- score-filter --filter word-count --min 5 --max 200 --score-field wc_score
"""
import argparse
import enum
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

import ray  # noqa: F401  (ensures the shims above are in place before ray imports)

from .executor import CuratorCppRayExecutor, ExecutionError, load_config


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--curator-cpp", required=True)
    parser.add_argument("--input-dir", required=True)
    parser.add_argument("--output-dir", required=True)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--files-per-partition", type=int)
    group.add_argument("--blocksize", help="e.g. 128MB, 512MiB (dask byte string)")
    parser.add_argument("--executor-config", help="JSON file, backends/utils.py config")
    parser.add_argument("--existing-executor-config", help="JSON file, base config")
    parser.add_argument("--env-vars", help='JSON object, e.g. \'{"OMP_NUM_THREADS": "4"}\'')
    parser.add_argument("--ray-address", default=None)
    parser.add_argument("--verbose", action="store_true",
                        help="per-partition input/retained row counts")
    parser.add_argument("pipeline", nargs=argparse.REMAINDER,
                        help="curator-cpp command after --")
    args = parser.parse_args()

    pipeline = list(args.pipeline)
    if pipeline and pipeline[0] == "--":
        pipeline = pipeline[1:]
    if not pipeline:
        parser.error("provide the curator-cpp pipeline command after --")

    import json
    executor = CuratorCppRayExecutor(
        cpp_path=args.curator_cpp,
        pipeline_args=pipeline,
        files_per_partition=args.files_per_partition,
        blocksize=args.blocksize,
        executor_config=load_config(args.executor_config) if args.executor_config else None,
        existing_config=(load_config(args.existing_executor_config)
                         if args.existing_executor_config else None),
        env_vars=json.loads(args.env_vars) if args.env_vars else None,
        ray_address=args.ray_address,
        verbose=args.verbose,
    )
    try:
        summary = executor.run(args.input_dir, args.output_dir)
    except ExecutionError as error:
        sys.exit(str(error))
    print(f"processed {summary['partitions']} partitions -> {summary['output_dir']}")


if __name__ == "__main__":
    main()
