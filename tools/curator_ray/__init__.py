"""curator_ray: run curator-cpp pipelines on Ray (Ray as scheduler only).

Mirrors the upstream nemo_curator/backends execution surface for curator-cpp:
file partitioning (FilePartitioningStage semantics), per-partition Ray tasks
running the curator-cpp CLI, and the backends/utils.py executor-config merge
with the env-var-override warning. Batch semantics stay identical to upstream:
one partition = one batch = one curator-cpp invocation with all its files.
"""
from .executor import CuratorCppRayExecutor, ExecutionError
from .partitioning import partition_files

__all__ = ["CuratorCppRayExecutor", "ExecutionError", "partition_files"]
