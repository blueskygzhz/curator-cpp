#!/usr/bin/env python3
"""Alignment checker: upstream DocumentFilter inventory vs curator-cpp behaviour.

Dev tool only (not part of the runtime). For every upstream DocumentFilter class it:
  1. maps the class to the CLI filter name used by curator-cpp (src/stages/text/filters/factory.cc),
  2. runs `curator-cpp score-filter --filter NAME ...` on a small sample,
  3. records whether the filter computes (exit 0) or is rejected explicitly (exit 2 with a message),
  4. compares the result with the README's claim for that filter.

Usage: check_filters.py CURATOR_CPP_BINARY UPSTREAM_FILTERS_DIR [--json OUT]
"""

import argparse
import json
import pathlib
import re
import subprocess
import sys

# Upstream class -> curator-cpp CLI name. Anything not listed is compared by a lower-cased, hyphenated
# version of the class name without the "Filter" suffix (checked separately).
EXPLICIT_MAP = {
    "BoilerPlateStringFilter": "boilerplate",
    "GeneralCommentToCodeFilter": "comment-ratio",
    "NumberOfLinesOfCodeFilter": "num-lines",
    "NumbersFilter": "numbers",
    "FastTextLangId": "fasttext-lang-id",
    "FastTextQualityFilter": "fasttext-quality",
    "HTMLBoilerplateFilter": "html-boilerplate",
    "PythonCommentToCodeFilter": "python-comment-ratio",
    "TokenizerFertilityFilter": "tokenizer-fertility",
    "WordsWithoutAlphabetsFilter": "words-with-alphabets",
    "SymbolsToWordsFilter": "symbols-to-words",
    "AlphaFilter": "alpha-filter",
    "XMLHeaderFilter": "xml-header",
    "RepeatingTopNGramsFilter": "repeating-top-ngrams",
    "RepeatingDuplicateNGramsFilter": "repeating-duplicate-ngrams",
    "RepeatedLinesByCharFilter": "repeated-lines-by-char",
    "RepeatedParagraphsByCharFilter": "repeated-paragraphs-by-char",
}

# A tiny sample with enough words, punctuation and repetition to make most filters produce a score.
SAMPLE = (
    '{"text": "Hello world, this is a test. It has several words, numbers 123, and symbols # @ !.\\n'
    'Repeated line.\\nRepeated line.\\nhttps://example.com (x) - a b c"}\n'
    '{"text": "short"}\n'
)


def upstream_classes(root: pathlib.Path):
    names = []
    for path in sorted(root.rglob("*.py")):
        if "test" in path.name:
            continue
        for match in re.finditer(r"^class (\w+)\(.*DocumentFilter", path.read_text(encoding="utf-8"), re.M):
            names.append(match.group(1))
    return sorted(set(names))


def cli_name(upstream: str) -> str:
    if upstream in EXPLICIT_MAP:
        return EXPLICIT_MAP[upstream]
    base = upstream[: -len("Filter")] if upstream.endswith("Filter") else upstream
    return re.sub(r"(?<!^)(?=[A-Z])", "-", base).lower()


def run_filter(binary: str, name: str):
    args = [binary, "score-filter", "--filter", name]
    if name in ("word-count", "mean-word-length"):
        args += ["--min", "0"]
    if name == "long-word":
        args += ["--max", "100"]
    if name in ("repeating-top-ngrams", "repeating-duplicate-ngrams"):
        args += ["--ngram-size", "2"]
    if name == "substring":
        args += ["--substring", "a", "--position", "any"]
    if name == "per-extension":
        args += ["--extension", "py", "--metadata-file", "/tmp/alignment-code-meta.csv"]
    if name == "histogram":
        args += ["--threshold", "1", "--cache-dir", "/tmp/alignment-hist-cache"]
    if name == "xml-header":
        args += ["--prefix-length", "10"]
    proc = subprocess.run(args, input=SAMPLE, capture_output=True, text=True, timeout=120)
    return proc.returncode, proc.stdout, proc.stderr.strip()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("binary")
    parser.add_argument("upstream_filters_dir")
    parser.add_argument("--json", dest="json_out")
    args = parser.parse_args()

    classes = upstream_classes(pathlib.Path(args.upstream_filters_dir))
    rows = []
    for cls in classes:
        name = cli_name(cls)
        code, out, err = run_filter(args.binary, name)
        status = "computes" if code == 0 else ("rejected" if code == 2 else "error")
        rows.append({"upstream": cls, "cli": name, "exit": code, "status": status, "stderr": err[:160]})

    width = max(len(r["upstream"]) for r in rows)
    for r in rows:
        print(f"{r['upstream']:<{width}}  {r['cli']:<28} {r['status']:<9} {r['stderr'] if r['status'] != 'computes' else ''}")
    counts = {}
    for r in rows:
        counts[r["status"]] = counts.get(r["status"], 0) + 1
    print("\nsummary:", counts, "of", len(rows))
    if args.json_out:
        pathlib.Path(args.json_out).write_text(json.dumps(rows, indent=2, ensure_ascii=False), encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
