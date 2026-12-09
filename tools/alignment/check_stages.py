#!/usr/bin/env python3
"""Stage-level alignment checker (name level).

For each upstream text/dedup stage class, reports whether curator-cpp mentions the class name anywhere
(implementation) and whether the Ray stage registry (src/stages/registry.cc) can build it. This is a
coarse map: a class implemented under another name (for example ExactDuplicateIdentification ->
exact_duplicate_ids) shows as missing here and must be checked by hand. Numerical parity is covered
by the parity tests, not by this script.

Usage: check_stages.py CURATOR_CPP_ROOT UPSTREAM_NEMO_CURATOR_ROOT
"""

import pathlib
import re
import subprocess
import sys


def upstream_stage_classes(root: pathlib.Path):
    names = set()
    for sub in ("stages/text", "stages/deduplication/exact", "stages/deduplication/shuffle_utils"):
        for path in (root / sub).rglob("*.py"):
            if "test" in path.name:
                continue
            for match in re.finditer(r"^class (\w+)\(.*(Stage|Filter|Modifier|Reader|Writer|Splitter|Joiner|Module)\b",
                                     path.read_text(encoding="utf-8"), re.M):
                names.add(match.group(1))
    return sorted(names)


def registered(cpp_root: pathlib.Path):
    text = (cpp_root / "src" / "stages" / "registry.cc").read_text(encoding="utf-8")
    text += (cpp_root / "src" / "stages" / "builtin_stages.cc").read_text(encoding="utf-8")
    return set(re.findall(r'register_stage\("(\w+)"', text))


def mentioned(cpp_root: pathlib.Path, name: str) -> bool:
    out = subprocess.run(["grep", "-rlw", name, "include", "src"], cwd=cpp_root, capture_output=True, text=True)
    return bool(out.stdout.strip())


def main() -> int:
    cpp_root, upstream_root = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])
    reg = registered(cpp_root)
    rows = []
    for name in upstream_stage_classes(upstream_root):
        rows.append((name, mentioned(cpp_root, name), name in reg))
    print(f"{'upstream class':<40} {'cpp mention':<12} {'ray-registered'}")
    for name, impl, reg_ok in rows:
        print(f"{name:<40} {str(impl):<12} {reg_ok}")
    print(f"\nupstream classes: {len(rows)}, with a C++ mention: {sum(r[1] for r in rows)}, "
          f"registered for Ray: {sum(r[2] for r in rows)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
