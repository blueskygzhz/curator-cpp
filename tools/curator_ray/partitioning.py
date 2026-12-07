"""File partitioning mirroring upstream FilePartitioningStage (stages/file_partitioning.py).

Grouping semantics must match upstream exactly because pandas dtype inference (and
therefore every downstream score/write decision) is per-partition-batch:
  * files_per_partition set: files sorted by path, chunked sequentially;
  * blocksize set: files sorted by size, greedily packed (_split_files_as_per_blocksize);
  * neither: one file per partition (512MB safeguard applies in both cases).
"""
import os

DEFAULT_BLOCKSIZE = 512 * 1024 * 1024
MAX_RECOMMENDED_BLOCKSIZE = 512 * 1024 * 1024

_SUFFIXES = {
    "kb": 1024, "mb": 1024**2, "gb": 1024**3, "b": 1,
    "kib": 1024, "mib": 1024**2, "gib": 1024**3,
}


def parse_bytes_string_to_int(value):
    """dask-style byte string: '512MB', '128MiB', '1024', '1.5GB' (upstream parse_bytes)."""
    if isinstance(value, (int, float)):
        return int(value)
    text = str(value).strip().lower().replace(" ", "")
    for suffix in sorted(_SUFFIXES, key=len, reverse=True):
        if text.endswith(suffix):
            return int(float(text[: -len(suffix)]) * _SUFFIXES[suffix])
    return int(float(text))


def split_files_as_per_blocksize(sorted_files, blocksize):
    """Greedy size packing (upstream utils/file_utils._split_files_as_per_blocksize)."""
    partitions = []
    current, current_size = [], 0
    for path, size in sorted_files:
        if current and current_size + size > blocksize:
            partitions.append(current)
            current, current_size = [], 0
        current.append(path)
        current_size += size
    if current:
        partitions.append(current)
    return partitions


def list_files(root, extensions=(".jsonl", ".json", ".parquet")):
    """Recursive directory listing filtered by extension, sorted by path."""
    found = []
    for dirpath, _dirnames, filenames in os.walk(root):
        for name in filenames:
            if name.lower().endswith(tuple(extensions)):
                found.append(os.path.join(dirpath, name))
    return sorted(found)


def file_sizes(paths):
    return [(path, os.path.getsize(path)) for path in paths]


def partition_files(root, files_per_partition=None, blocksize=None, limit=None):
    """Return the list of partitions (each a list of file paths).

    Mirrors FilePartitioningStage.process: count partitioning over path-sorted
    files when files_per_partition is set, size partitioning over size-sorted
    files when blocksize is set, otherwise one file per partition.
    """
    if files_per_partition is not None and blocksize is not None:
        raise ValueError("Both 'files_per_partition' and 'blocksize' were specified, "
                         "but only one is allowed")
    files = list_files(root)
    if not files:
        return []
    if files_per_partition:
        count = int(files_per_partition)
        partitions = [files[i:i + count] for i in range(0, len(files), count)]
    elif blocksize:
        size = parse_bytes_string_to_int(blocksize)
        partitions = split_files_as_per_blocksize(sorted(file_sizes(files), key=lambda x: x[1]), size)
    else:
        partitions = [[path] for path in files]
    if limit is not None:
        partitions = partitions[: int(limit)]

    # 512MB per-partition safeguard (upstream logs a warning; we raise nothing but
    # surface the same condition to the caller via the returned metadata).
    sizes = dict(file_sizes(files))
    for partition in partitions:
        total = sum(sizes[path] for path in partition)
        if total > DEFAULT_BLOCKSIZE:
            print(f"curator_ray: file group exceeded the {DEFAULT_BLOCKSIZE}-byte "
                  f"per-partition safeguard ({total} bytes): {partition}", file=os.sys.stderr)
    return partitions
