from __future__ import annotations

import ast
import contextlib
import csv
import io
import json
import math
import os
import random
import re
import subprocess
import sys
import tempfile
import time
import uuid
from abc import ABC, abstractmethod
from collections.abc import Callable, Generator, Iterable
from dataclasses import dataclass, field
from typing import Any, Generic, Literal, TypeVar

T = TypeVar("T")

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

try:
    import pandas as pd
except ImportError:
    sys.exit(77)

try:
    import pyarrow as pa
except ImportError:
    # Only needed for postponed-free annotations in the upstream task classes we exec.
    pa = SimpleNamespace(Table=pd.DataFrame, DataFrame=pd.DataFrame)

import hashlib
import itertools
import os
import posixpath
import uuid


def split_protocol(urlpath):
    # fsspec.utils.split_protocol substitute for the protocol cases exercised in parity.
    if "://" not in urlpath:
        return None, urlpath
    protocol = urlpath.split("://", 1)[0]
    if protocol and re.match(r"^[a-zA-Z0-9+.-]+$", protocol):
        return protocol, urlpath[len(protocol) + 3:]
    return None, urlpath


class ProcessingStage:
    @classmethod
    def __class_getitem__(cls, _):
        return cls


@dataclass
class DocumentBatch:
    dataset_name: str
    data: pd.DataFrame
    _metadata: object = None
    _stage_perf: object = None
    task_id = "test"

    def to_pandas(self):
        return self.data


class TestLogger:
    def info(self, *args):
        pass

    def warning(self, *args):
        pass


logger = TestLogger()
workspace = Path(__file__).resolve().parents[2]
upstream = os.environ.get("CURATOR_UPSTREAM_ROOT")
roots = [Path(upstream)] if upstream else [workspace / "Curator", workspace]
root = next((path / "nemo_curator" / "stages" / "text" for path in roots
             if (path / "nemo_curator" / "stages" / "text").is_dir()), None)
if root is None:
    if upstream:
        raise FileNotFoundError(f"NeMo Curator sources not found: {upstream}")
    print("Skipping parity test: NeMo Curator sources not found")
    sys.exit(77)


def load_definitions(path, *names, owner=None):
    nodes = ast.parse(path.read_text(encoding="utf-8"), filename=str(path)).body
    if owner is not None:
        nodes = next(node.body for node in nodes if isinstance(node, ast.ClassDef) and node.name == owner)
    def definition_name(node):
        if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
            return node.targets[0].id
        return getattr(node, "name", None)

    selected = [node for node in nodes if definition_name(node) in names]
    assert len(selected) == len(names), (path, names)
    module = ast.Module(body=selected, type_ignores=[])
    exec(compile(module, str(path), "exec"), globals())


try:
    import regex
    has_regex = True
except ImportError:
    has_regex = False

    def compile_posix(pattern):
        if pattern == "[[:alpha:]]":
            # This fallback is used only with fixtures where isalpha matches Alphabetic.
            return SimpleNamespace(search=lambda word: any(char.isalpha() for char in word))
        return re.compile({"[[:digit:]]": "[0-9]"}[pattern])

    regex = SimpleNamespace(compile=compile_posix)


load_definitions(root / "filters/doc_filter.py", "DocumentFilter")
load_definitions(root / "utils/text_utils.py", "get_word_splitter", "get_sentences", "get_paragraphs", "get_ngrams",
                 "is_paragraph_indices_in_top_or_bottom_only")
load_definitions(root / "utils/constants.py", "end_marks", "white_space_list", "regex_alphanum", "regex_digit",
                 "regex_paren", "regex_url", "regex_alpha", "regex_hash", "ellipsis_marks", "policy_substrings",
                 "common_english_words", "bullet_list")
load_definitions(
    root / "filters/heuristic/string.py", "WordCountFilter", "LongWordFilter", "MeanWordLengthFilter",
    "NonAlphaNumericFilter", "NumbersFilter", "WhiteSpaceFilter", "ParenthesesFilter", "UrlsFilter", "PunctuationFilter",
    "SymbolsToWordsFilter", "BoilerPlateStringFilter", "WordsWithoutAlphabetsFilter", "CommonEnglishWordsFilter",
    "EllipsisFilter", "BulletsFilter", "PornographicUrlsFilter", "SubstringFilter",
)
load_definitions(
    root / "filters/heuristic/repetition/repetition.py", "RepeatedLinesFilter", "RepeatedParagraphsFilter",
    "RepeatedLinesByCharFilter", "RepeatedParagraphsByCharFilter", "RepeatingTopNGramsFilter", "RepeatingDuplicateNGramsFilter",
)
load_definitions(
    root / "filters/heuristic/code/code.py", "NumberOfLinesOfCodeFilter", "XMLHeaderFilter", "AlphaFilter",
    "PerExtensionFilter",
)
load_definitions(root / "filters/histogram/histogram.py", "HistogramFilter")
load_definitions(root / "modifiers/doc_modifier.py", "DocumentModifier")
load_definitions(root / "modifiers/string/newline_normalizer.py", "THREE_OR_MORE_NEWLINES_REGEX",
                 "THREE_OR_MORE_WINDOWS_NEWLINES_REGEX", "NewlineNormalizer")
load_definitions(root / "modifiers/string/line_remover.py", "LineRemover")
load_definitions(root / "modifiers/string/quotation_remover.py", "QuotationRemover")
load_definitions(root / "modifiers/string/slicer.py", "Slicer")
load_definitions(root / "modifiers/string/url_remover.py", "URL_REGEX", "UrlRemover")
load_definitions(root / "modifiers/fasttext/fasttext_label.py", "FastTextLabelModifier")
load_definitions(root / "modifiers/string/c4.py", "BoilerPlateStringModifier")
package_root = root.parents[1]
load_definitions(package_root / "utils/hash_utils.py", "get_deterministic_hash")
load_definitions(package_root / "utils/grouping.py", "split_by_chunk_size", "split_into_n_chunks", "pairwise")
load_definitions(package_root / "utils/file_utils.py", "get_default_file_extensions", "filter_files_by_extension",
                 "infer_dataset_name_from_path", "parse_bytes_string_to_int", "FILETYPE_TO_DEFAULT_EXTENSIONS")
load_definitions(package_root / "tasks/interleaved.py", "build_source_ref", "parse_source_ref",
                 owner="InterleavedBatch")
load_definitions(package_root / "eval/llm_judge/workflow.py", "_keep_judge_score", "FilterOperator")
load_definitions(root / "modifiers/string/markdown_remover.py", "MARKDOWN_BOLD_REGEX", "MARKDOWN_ITALIC_REGEX",
                 "MARKDOWN_UNDERLINE_REGEX", "MARKDOWN_LINK_REGEX", "MarkdownRemover")
load_definitions(root.parent / "deduplication/id_generator.py", "IdGeneratorBase", "CURATOR_DEDUP_ID_STR")
load_definitions(root / "deduplication/removal.py", "process", owner="TextDuplicatesRemovalStage")
upstream_remove_duplicates = process
load_definitions(
    root / "filters/score_filter.py",
    "Score",
    "Filter",
    "ScoreFilter",
    "_filter_name",
    "_get_filter_stage_name",
    "_format_single_field_list",
    "_format_field_list",
    "_validate_and_normalize_filters",
)
load_definitions(root / "io/writer/jsonl.py", "write_data", owner="JsonlWriter")


def records(output):
    return [json.loads(line) for line in output.split("\n") if line.strip()]


def encode(rows):
    return "".join(json.dumps(row, ensure_ascii=True) + "\n" for row in rows)


def cli(*args, input_data):
    return subprocess.run(
        [sys.argv[1], "score-filter", *args], input=input_data, capture_output=True, text=True, encoding="utf-8"
    )


def compare(name, filter_obj, rows, *args, field="text", score="score", invert=False):
    batch = DocumentBatch("test", pd.DataFrame(rows))
    result = ScoreFilter(filter_obj, text_field=field, score_field=score, invert=invert).process(batch)
    output = io.StringIO()
    write_data(SimpleNamespace(fields=None, write_kwargs={}), result, output)
    result = cli(
        "--filter", name, "--text-field", field, "--score-field", score,
        *(["--invert"] if invert else []), *args, input_data=encode(rows),
    )
    assert result.returncode == 0, result.stderr
    got, expected = records(result.stdout), records(output.getvalue())
    assert len(got) == len(expected), (got, expected)
    for actual, wanted in zip(got, expected):
        assert actual.keys() == wanted.keys(), (actual, wanted)
        assert type(actual[score]) is type(wanted[score]), (actual, wanted)
        if isinstance(wanted[score], float):
            assert math.isclose(actual[score], wanted[score], abs_tol=1e-10), (actual, wanted)
            actual[score] = wanted[score]
        assert actual == wanted, (actual, wanted)
    if not expected:
        assert result.stdout == output.getvalue(), repr(result.stdout)
    if any("中" in row[field] for row in expected):
        assert "中" in result.stdout, result.stdout


def compare_chain():
    rows = [
        {"text": "z", "body": "long a", "score": -1},
        {"text": "zz", "body": "no", "id": 2},
        {"text": "", "body": None, "id": 3},
        {"text": "z a", "body": "e\u0301\u3000中文文", "id": 4},
    ]
    chain = ScoreFilter(
        [WordCountFilter(1, 2), LongWordFilter(2), MeanWordLengthFilter(0, 10)],
        text_field=["text", "body", "body"], score_field=["score", "score", "mean"],
        invert=[False, True, False],
    )
    output = io.StringIO()
    write_data(SimpleNamespace(fields=None, write_kwargs={}), chain.process(DocumentBatch("test", pd.DataFrame(rows))), output)
    result = subprocess.run([sys.argv[2], "run-chain"], input=encode(rows), capture_output=True, text=True, encoding="utf-8")
    assert result.returncode == 0, result.stderr
    assert records(result.stdout) == records(output.getvalue()), (result.stdout, output.getvalue())


def compare_split_stages():
    rows = [
        {"text": "a bb", "words": -1, "id": 1},
        {"text": "verylong word", "words": -1, "id": 2},
        {"text": "中", "words": -1, "id": 3},
        {"text": "a b", "words": -1, "id": 4},
    ]
    filters = [WordCountFilter(2, 3), MeanWordLengthFilter(1.5, 3)]
    score = Score(filters, score_field=["words", "mean"])
    select = Filter(filters, filter_field=["words", "mean"], invert=[False, True])
    expected_scores = score.process(DocumentBatch("test", pd.DataFrame(rows)))
    output = io.StringIO()
    writer = SimpleNamespace(fields=None, write_kwargs={})
    write_data(writer, expected_scores, output)
    result = subprocess.run([sys.argv[2], "score"], input=encode(rows), capture_output=True, text=True, encoding="utf-8")
    assert result.returncode == 0, result.stderr
    assert records(result.stdout) == records(output.getvalue()), (result.stdout, output.getvalue())

    numeric_rows = [{key: value for key, value in row.items() if key != "text"} for row in records(result.stdout)]
    expected_filtered = select.process(DocumentBatch("test", pd.DataFrame(numeric_rows)))
    output = io.StringIO()
    write_data(writer, expected_filtered, output)
    result = subprocess.run([sys.argv[2], "filter"], input=encode(numeric_rows), capture_output=True, text=True, encoding="utf-8")
    assert result.returncode == 0, result.stderr
    assert records(result.stdout) == records(output.getvalue()), (result.stdout, output.getvalue())


def compare_writer_projection():
    rows = [
        {"text": "a/b\b\f\n\r\t\0\x1f\x7f\u0085\u2028\u2029😀", "字😀": {"é": ["中/😀", "\\\""]}, "id": 1},
        {"text": "second", "id": 2},
    ]
    args = ("--filter", "word-count", "--min", "0", "--score-field", "words")
    stage = ScoreFilter(WordCountFilter(0), score_field="words")
    for input_rows, options in ((rows, args), ([{"text": ""}], ("--filter", "word-count", "--score-field", "words"))):
        batch = stage.process(DocumentBatch("test", pd.DataFrame(input_rows))) if input_rows is rows else (
            ScoreFilter(WordCountFilter(), score_field="words").process(DocumentBatch("test", pd.DataFrame(input_rows)))
        )
        projection = ["words", "字😀", "text"] if input_rows is rows else ["words", "text"]
        for force_ascii in (False, True):
            output = io.StringIO()
            write_data(SimpleNamespace(fields=projection, write_kwargs={"force_ascii": force_ascii}), batch, output)
            field_args = [item for field in projection for item in ("--output-field", field)]
            result = cli(*options, *field_args, *(["--force-ascii"] if force_ascii else []), input_data=encode(input_rows))
            assert result.returncode == 0, result.stderr
            assert result.stdout == output.getvalue(), (repr(result.stdout), repr(output.getvalue()))
    for projection, error_type in ((["absent"], KeyError), (["text", "text"], ValueError)):
        try:
            write_data(SimpleNamespace(fields=projection, write_kwargs={}), stage.process(DocumentBatch("test", pd.DataFrame(rows))), io.StringIO())
        except error_type:
            pass
        else:
            raise AssertionError(f"Upstream did not reject projection {projection!r}")
        field_args = [item for field in projection for item in ("--output-field", field)]
        result = cli(*args, *field_args, input_data=encode(rows))
        assert result.returncode == 1 and result.stdout == "", result


def compare_jsonl_write():
    # Byte-level parity of the JSONL write path against the pandas to_json rendering
    # that the upstream JsonlWriter relies on. Nested structures intentionally carry
    # only strings: numeric normalization inside nested containers is a documented
    # deviation (pyarrow round-trip cannot be verified on this machine).
    cases = [
        [{"a": 1, "b": 2.5, "c": "x/y", "d": None, "e": True, "nested": {"k": "v"},
          "arr": ["中/😀", "z"]},
         {"a": 3, "c": None, "d": 0.0, "f": "new", "nested": None, "arr": []},
         {"a": 4.0, "b": None}],
        [{"n": value} for value in
         (0.1, 1 / 3, -0.0, 2.0, 1e16, 1e17, 1e-17, 9007199254740993, -5)],
        [{"s": "quote\"back\\slash\nnewline\t", "empty": ""},
         {"s": None, "extra": "only here"}],
        [{"big": 123456789012345678, "ok": False}, {"big": None}],
    ]
    for rows in cases:
        expected = pd.DataFrame(rows).to_json(lines=True, orient="records", force_ascii=False)
        result = subprocess.run([sys.argv[2], "pipeline"],
                                input=encode([{"op": "jsonl-write", "rows": rows}]),
                                capture_output=True, text=True, encoding="utf-8")
        assert result.returncode == 0, result.stderr
        (record,) = records(result.stdout)
        assert record["lines"] == expected, (rows, record["lines"], expected)


def compare_float_format():
    # Randomized differential parity for the two double formatters: py_float_repr must
    # match CPython repr(float) (shortest round-trip) and pandas_json_double must match
    # pandas to_json double rendering, bit-for-bit across magnitudes and signs.
    rng = random.Random(20261207)
    values = [0.0, -0.0, 1.0, -1.0, 0.1, 1 / 3, 2.0, 1e16, 1e15, 1e-4, 1e-5, 5e-324,
              1.7976931348623157e308, 2.2250738585072014e-308, 9007199254740993.0,
              9007199254740992.0, 1234567890.12345, 1e100, 1e-100, 3.141592653589793,
              -273.15, 6.02e23, 0.5, 4.9e-324, 2.0**53, 2.0**53 + 2.0]
    for _ in range(400):
        values.append(rng.uniform(-1e6, 1e6))
        values.append(rng.uniform(-1, 1) * float(10 ** rng.randint(-307, 307)))
        values.append(float(rng.randint(-2**53, 2**53)))
        values.append(rng.random())
    rows = [{"op": "float-format", "v": value} for value in values]
    result = subprocess.run([sys.argv[2], "pipeline"], input=encode(rows),
                            capture_output=True, text=True, encoding="utf-8")
    assert result.returncode == 0, result.stderr
    got = records(result.stdout)
    assert len(got) == len(values), (len(got), len(values))
    for value, record in zip(values, got):
        assert record["repr"] == repr(value), (value, record["repr"], repr(value))
        expected = pd.DataFrame([{"x": value}]).to_json(orient="records")
        assert record["pandas"] == expected[len('[{"x":'):-2], (value, record["pandas"], expected)


def compare_heuristic_filters():
    texts = ["", "\u3000", "\b\x00 12٣４", "a,?!\n中🙂", "[⟨⟩]{}（）()", "A.\r\nA\u00a0\n\n中！",
             "a\na\na \n\t\n中", "first\n\nfirst\n\n \n\nfirst\n\n", "\n\nA\n\n\n\nB\n\n",
             "中 http://a%20x?q=a.b<em> https://b(2),%Z0 http:// http:/// HTTP://X https://中",
             "http://a!*$-_@.&+/:=?#~(), http://%Aa and https://%xx https://[::1]",
             'one\"\n two\'\n three?\u2003\n fourth!']
    rows = [{"id": i, "text": text} for i, text in enumerate(texts)]
    filters = [
        ("non-alpha-numeric", NonAlphaNumericFilter, "--max", 1.0),
        ("numbers", NumbersFilter, "--max", 1.0),
        ("white-space", WhiteSpaceFilter, "--max", 1.0),
        ("parentheses", ParenthesesFilter, "--max", 1.0),
        ("urls", UrlsFilter, "--max", 1.0),
        ("punctuation", PunctuationFilter, "--max", 1.0),
        ("repeated-lines", RepeatedLinesFilter, "--min", 0.0),
        ("repeated-paragraphs", RepeatedParagraphsFilter, "--min", 0.0),
        ("repeated-lines-by-char", RepeatedLinesByCharFilter, "--min", 0.0),
        ("repeated-paragraphs-by-char", RepeatedParagraphsByCharFilter, "--min", 0.0),
    ]
    for name, implementation, option, wide in filters:
        compare(name, implementation(), rows)
        compare(name, implementation(wide), rows, option, str(wide))
        compare(name, implementation(0.5), rows, option, "0.5", invert=True)


def compare_url_and_substring_filters():
    rows = [{"text": text, "id": i} for i, text in enumerate([
        "", "http://example.com/porn/x", "https://a.b/c?porn=1", "http://xpornhub.com ok", "no urls here",
        "http://safe.com http://porn.org", "HTTP://PORN.NET/x", "http://%20porn%20.com", "www.porn.com not a url",
        "http://a.b http://", "https://por", "http://porn", "htp://porn", "http://porn,next", "ahttps://x.porn",
        "http://porn, http://safe", "http://safe,(porn)", "http://p%6Frn.com", "por n", "porn",
    ])]
    compare("pornographic-urls", PornographicUrlsFilter(), rows)

    rows = [{"text": text, "id": i} for i, text in enumerate([
        "prefix body", "body suffix", "pre body fix", "\u4e2d\u6587\u5b57\u7b26\u4e32", "",
        "match", "amatchb", " prefix body", "body suffix ",
    ])]
    compare("substring", SubstringFilter("pre", "prefix"), rows, "--substring", "pre", "--position", "prefix")
    compare("substring", SubstringFilter("fix", "suffix"), rows, "--substring", "fix", "--position", "suffix")
    compare("substring", SubstringFilter("match", "any"), rows, "--substring", "match", "--position", "any")
    compare("substring", SubstringFilter("", "any"), rows, "--substring", "", "--position", "any")
    compare("substring", SubstringFilter("\u4e2d\u6587", "prefix"), rows, "--substring", "\u4e2d\u6587", "--position", "prefix")
    for options in (["--filter", "substring", "--substring", "x", "--position", "middle"],
                    ["--filter", "substring", "--position", "prefix"],
                    ["--filter", "substring", "--substring", "x"],
                    ["--filter", "substring", "--substring", "x", "--position", "any", "--min", "1"],
                    ["--filter", "pornographic-urls", "--min", "1"],
                    ["--filter", "word-count", "--substring", "x", "--position", "prefix"]):
        result = cli(*options, input_data=encode(rows))
        assert result.returncode == 2 and not result.stdout, options


def compare_newline_normalizer():
    texts = ["", "\n\n\nA\r\n\r\n\r\n", "a\r\n\n\n\r\n\r\n\r\n中", "\r\r\r", "\r\n\r\n\n\r\n", "A\n\nB"]
    rows = [{"body": text, "id": i} for i, text in enumerate(texts)]
    normalizer = NewlineNormalizer()
    expected = [{**row, "body": normalizer.modify_document(row["body"])} for row in rows]
    result = subprocess.run([sys.argv[1], "normalize-newlines", "--text-field", "body"], input=encode(rows),
                            capture_output=True, text=True, encoding="utf-8")
    assert result.returncode == 0, result.stderr
    assert records(result.stdout) == expected, (result.stdout, expected)


def compare_auto_ids():
    binary = str(Path(sys.argv[1]).resolve())
    with tempfile.TemporaryDirectory() as tmp:
        directory = Path(tmp)
        paths = ["第一组.jsonl", "second-" + 100 * "x" + ".jsonl"]
        groups = [[{"text": "中"}, {"text": ""}], [{"text": "中"}, {"text": ""}, {"text": "a"}]]
        for path, rows in zip(paths, groups):
            (directory / path).write_text(encode(rows), encoding="utf-8")
        arguments = [binary, "exact-dedup", "--id-registry", "exact_id_generator.json"]
        arguments.extend(value for path in paths for value in ("--input", path))
        result = subprocess.run(arguments, cwd=directory, capture_output=True, text=True, encoding="utf-8")
        assert result.returncode == 0, result.stderr
        assert records(result.stdout) == [{"_curator_dedup_id": 2}, {"_curator_dedup_id": 3}]
        registry_path = directory / "exact_id_generator.json"
        registry = registry_path.read_text(encoding="utf-8")
        generator = IdGeneratorBase()
        generator.register_batch(paths, 5)
        assert json.loads(registry) == {
            "next_id": generator.next_id, "batch_registry": {k: list(v) for k, v in generator.batch_registry.items()},
        }
        (directory / "ids.jsonl").write_text(result.stdout, encoding="utf-8")
        command = [binary, "remove-duplicates", "--ids-to-remove", "ids.jsonl", "--id-registry", registry_path.name,
                   "--duplicate-id-field", CURATOR_DEDUP_ID_STR, "--drop-id-field", *arguments[4:]]
        applied = subprocess.run(command, cwd=directory, capture_output=True, text=True, encoding="utf-8")
        assert applied.returncode == 0 and records(applied.stdout) == [*groups[0], groups[1][-1]], applied
        result = subprocess.run(arguments, cwd=directory, capture_output=True, text=True, encoding="utf-8")
        assert result.returncode == 1 and result.stdout == "" and "will not overwrite" in result.stderr, result
        assert registry_path.read_text(encoding="utf-8") == registry


def compare_remove_duplicates():
    binary = str(Path(sys.argv[1]).resolve())
    with tempfile.TemporaryDirectory() as tmp:
        directory = Path(tmp)
        paths = ["first.jsonl", "第二.jsonl"]
        rows = [{"text": "first"}, {"text": "skip"}, {"text": "last"}]
        (directory / paths[0]).write_text(encode(rows[:2]), encoding="utf-8")
        (directory / paths[1]).write_text(encode(rows[2:]), encoding="utf-8")

        generator = IdGeneratorBase(start_id=9007199254740993)
        generator.register_batch(["other.jsonl"], 2)
        generator.register_batch(paths, len(rows))
        first, last = generator.get_batch_range(paths, None)
        registry = {"next_id": generator.next_id, "batch_registry": generator.batch_registry}
        (directory / "registry.json").write_text(json.dumps(registry, indent=2), encoding="utf-8")
        removals = [{"target": first - 1}, {"target": first + 1}, {"target": first + 1}, {"target": last + 1}]
        (directory / "remove.jsonl").write_text(encode(removals), encoding="utf-8")
        batch = DocumentBatch("test", pd.DataFrame(rows).assign(**{CURATOR_DEDUP_ID_STR: range(first, last + 1)}), {})
        stage = SimpleNamespace(id_field=CURATOR_DEDUP_ID_STR, duplicate_id_field="target", read_kwargs={},
                                drop_id_field=True, ids_to_remove_path="remove.jsonl", _log_metrics=lambda metrics: None)

        def read_parquet(path, *, filters, columns):
            assert path == "remove.jsonl" and columns == ["target"]
            assert filters == [("target", ">=", first), ("target", "<=", last)]
            return pd.DataFrame([row for row in removals if first <= row["target"] <= last])

        with patch.object(pd, "read_parquet", side_effect=read_parquet):
            expected = upstream_remove_duplicates(stage, batch).to_pandas().to_dict("records")
        command = [binary, "remove-duplicates", "--ids-to-remove", "remove.jsonl", "--duplicate-id-field", "target",
                   "--id-registry", "registry.json", "--drop-id-field", "--output-field", "text"]

        def run(input_paths):
            inputs = [value for path in input_paths for value in ("--input", path)]
            return subprocess.run(command + inputs, cwd=directory, capture_output=True, text=True, encoding="utf-8")

        result = run(paths)
        assert result.returncode == 0 and records(result.stdout) == expected == [rows[0], rows[2]], result
        result = run(paths[::-1])
        assert result.returncode == 1 and not result.stdout and "file group not found" in result.stderr, result
        (directory / paths[1]).write_text(encode(rows[2:] * 2), encoding="utf-8")
        result = run(paths)
        assert result.returncode == 1 and not result.stdout and "range does not match" in result.stderr, result

        # An existing internal ID is used even when the registry has no matching group.
        explicit = [{"text": "keep", CURATOR_DEDUP_ID_STR: last}, {"text": "skip", CURATOR_DEDUP_ID_STR: first + 1}]
        (directory / "explicit.jsonl").write_text(encode(explicit), encoding="utf-8")
        result = run(["explicit.jsonl"])
        assert result.returncode == 0 and records(result.stdout) == [{"text": "keep"}], result
        (directory / "explicit.jsonl").write_text(encode([dict(row, text="same") for row in explicit]), encoding="utf-8")
        result = subprocess.run([binary, "exact-dedup", "--id-registry", "unused.json", "--input", "explicit.jsonl"],
                                cwd=directory, capture_output=True, text=True, encoding="utf-8")
        assert result.returncode == 0 and records(result.stdout) == [{CURATOR_DEDUP_ID_STR: first + 1}], result
        assert json.loads((directory / "unused.json").read_text()) == {"next_id": 0, "batch_registry": {}}


def compare_cli_chain():
    rows = [{"text": text, "id": i} for i, text in enumerate(["a bb.", "3 3", "a", "hello there", "3 words."])]
    filters = [WordCountFilter(2, 3), NumbersFilter(0.5), PunctuationFilter(0.0)]
    fields = ["words", "digits", "punct"]
    stage = ScoreFilter(filters, score_field=fields, invert=[False, False, True])
    output = io.StringIO()
    write_data(SimpleNamespace(fields=None, write_kwargs={}), stage.process(DocumentBatch("test", pd.DataFrame(rows))), output)
    result = cli("--filter", "word-count", "--min", "2", "--max", "3", "--score-field", "words",
                 "--filter", "numbers", "--max", "0.5", "--score-field", "digits",
                 "--filter", "punctuation", "--max", "0", "--score-field", "punct", "--invert", input_data=encode(rows))
    assert result.returncode == 0, result.stderr
    assert records(result.stdout) == records(output.getvalue()), (result.stdout, output.getvalue())
    result = cli("--filter", "word-count", "--score-field", "words", "--filter", "numbers", input_data=encode(rows))
    assert result.returncode == 2 and not result.stdout, result


def compare_english_filters():
    documents = ["", "\u3000", "### # ## a#a ... […] -»", "the THE and and, with be", "terms OF Use\n\nBody",
                 "\n\nPrivacy Policy\n\n", "LOREM IPSUM\n\nAnything", "7 ٤ 中 é Z🙂", "a READ MORE\u2003\nnormal!",
                 "\u3000• bullet\n- dash\n◦ dot", "\n".join(f" {mark} word" for mark in sorted(bullet_list))]
    if has_regex:
        documents.append("\u0345 \u05b0 7 中")
    rows = [{"text": text, "id": i} for i, text in enumerate(documents)]
    filters = [
        ("symbols-to-words", SymbolsToWordsFilter, "--max", 1.0),
        ("words-with-alphabets", WordsWithoutAlphabetsFilter, "--min", 0.0),
        ("ellipsis", EllipsisFilter, "--max", 1.0),
        ("bullets", BulletsFilter, "--max", 1.0),
    ]
    for name, factory, option, cutoff in filters:
        compare(name, factory(), rows)
        compare(name, factory(cutoff), rows, option, str(cutoff))
    compare("boilerplate", BoilerPlateStringFilter(), rows)
    compare("boilerplate", BoilerPlateStringFilter(max_boilerplate_string_ratio=1.0), rows, "--max", "1")
    compare("common-english-words", CommonEnglishWordsFilter(), rows)
    compare("common-english-words", CommonEnglishWordsFilter(0, False), rows, "--min", "0", "--count-all")

    repeated = ["", "short", "a a a a a a", "é\u3000é\t é\né é é", "中🙂 中🙂 中🙂 中🙂 中🙂 中🙂"]
    rows = [{"text": text, "id": i} for i, text in enumerate(repeated)]
    duplicate_rows = rows + [{"text": "中🙂 b 中🙂 b 中🙂 b", "id": len(rows)}]
    for n in (2, 3, 5, 10):
        compare("repeating-top-ngrams", RepeatingTopNGramsFilter(n, 1.0), rows,
                "--ngram-size", str(n), "--max", "1")
        compare("repeating-duplicate-ngrams", RepeatingDuplicateNGramsFilter(n, 1.0), duplicate_rows,
                "--ngram-size", str(n), "--max", "1")
    # Upstream resolves ties using set order; the C++ port chooses the first occurrence.
    # The score column is float64 and to_json renders 10 significant digits.
    tied = cli("--filter", "repeating-top-ngrams", "--max", "1", "--score-field", "score",
               input_data=encode([{"text": "a b bbb"}]))
    assert tied.returncode == 0, tied.stderr
    (expected_line,) = pd.DataFrame([{"score": 3 / 7}]).to_json(
        lines=True, orient="records", force_ascii=False).splitlines()
    assert records(tied.stdout)[0]["score"] == json.loads(expected_line)["score"]
    invalid = cli("--filter", "repeating-top-ngrams", "--ngram-size", "0", input_data=encode(rows))
    assert invalid.returncode == 2 and not invalid.stdout, invalid


def compare_code_filters():
    line_rows = [{"text": text, "id": i} for i, text in enumerate(
        ["", "a", "a\nb", "a\nb\nc", "a\n\nb", "\u4e2d\n\u6587", "a\n", "\n", "\n\n\n", "a\r\nb"])]
    compare("num-lines", NumberOfLinesOfCodeFilter(), line_rows)
    compare("num-lines", NumberOfLinesOfCodeFilter(2, 3), line_rows, "--min", "2", "--max", "3")
    compare("num-lines", NumberOfLinesOfCodeFilter(1, 1), line_rows, "--min", "1", "--max", "1", invert=True)

    header = "<?xml version="
    xml_rows = [{"text": text, "id": i} for i, text in enumerate(
        ["no header", header + "1.0>", "slightly offset " + header, "\u4e2d" + header, "<?xml version",
         " " + header, header, "x" * 99 + header, "x" * 100 + header, "a\n" + header])]
    compare("xml-header", XMLHeaderFilter(), xml_rows)
    for length in ("0", "5", "20", "101", "-5"):
        compare("xml-header", XMLHeaderFilter(int(length)), xml_rows, "--prefix-length", length)

    if not has_regex:
        # The C++ port uses the `regex` module's [[:alpha:]] table, which is wider than str.isalpha().
        print("Skipping alpha-filter comparison: the `regex` module is unavailable")
        return
    alpha_rows = [{"text": text, "id": i} for i, text in enumerate(
        ["full of alphabet", "<>?$#@!", "mixed <>", "\u4e2d\U0001f642", "\u0345", "\u05b0 7 \u4e2d",
         "\u088f", "\u1dfa", "12345", "\u0301", "a\u0301b"])]
    compare("alpha-filter", AlphaFilter(), alpha_rows)
    compare("alpha-filter", AlphaFilter(0.0), alpha_rows, "--min", "0")
    compare("alpha-filter", AlphaFilter(0.5), alpha_rows, "--min", "0.5")
    compare("alpha-filter", AlphaFilter(1.0), alpha_rows, "--min", "1", invert=True)

    # Upstream divides by len(source) and raises ZeroDivisionError for an empty document.
    empty = [{"text": ""}]
    try:
        ScoreFilter(AlphaFilter(), text_field="text", score_field="score").process(
            DocumentBatch("test", pd.DataFrame(empty)))
    except ZeroDivisionError:
        pass
    else:
        raise AssertionError("Upstream did not raise ZeroDivisionError for an empty document")
    result = cli("--filter", "alpha-filter", "--score-field", "score", input_data=encode(empty))
    assert result.returncode == 1 and not result.stdout and "ZeroDivisionError" in result.stderr, result


def compare_english_preset():
    try:
        import yaml
    except ImportError:
        print("Skipping English preset YAML comparison: PyYAML is unavailable")
        return
    config = root.parents[1] / "config" / "text" / "heuristic_filter_english_pipeline.yaml"
    stages = yaml.safe_load(config.read_text(encoding="utf-8"))["stages"]
    filters = []
    for stage in stages:
        if stage["_target_"].endswith(".ScoreFilter"):
            options = dict(stage["filter_obj"])
            filters.append(globals()[options.pop("_target_").split(".")[-1]](**options))
    assert len(filters) == 28
    clean = ("The bright morning opened with a quiet breeze and soft light across the valley. "
             "Several curious travelers followed an old trail to a village where farmers offered fresh bread "
             "and warm soup. Before sunset they crossed a stone bridge, watched the river sparkle, "
             "then climbed towards distant hills to see the stars emerge above the forest.")
    rows = [{"body": text, "id": i} for i, text in enumerate([clean, "short", "Privacy policy! " + clean,
                                                               clean + "\n\n" + clean, clean + "\n• item"])]
    for case in (rows, [rows[1]]):
        batch = DocumentBatch("test", pd.DataFrame(case))
        for filter_obj in filters:
            batch = ScoreFilter(filter_obj, text_field="body").process(batch)
        output = io.StringIO()
        write_data(SimpleNamespace(fields=["id", "body"], write_kwargs={}), batch, output)
        if case is rows:
            assert [row["id"] for row in records(output.getvalue())] == [0, 4]
        result = cli("--preset", "english", "--text-field", "body", "--output-field", "id", "--output-field", "body",
                     input_data=encode(case))
        assert result.returncode == 0, result.stderr
        assert result.stdout == output.getvalue(), (result.stdout, output.getvalue())
    result = cli("--preset", "english", "--filter", "word-count", input_data=encode(rows))
    assert result.returncode == 2 and not result.stdout, result


def compare_modifiers():
    texts = [
        "", " ", "\n", "a\n\nb", "keep\ndrop\n\n x ", "x\nx\ny", "\n\n\nA\r\n\r\n\r\n",
        '"quoted"', '"a\nb"', '"a\nb"\nc"', ' "q" ', '""', '"ab"', '"\n"', '"\n"x"', '"中"', '"\u00a0x\u3000"',
        "a HTTP://X www.Y ftp://z httpſ://q", "https://a.b/c?d=e#f", "www.x", "http://", "HTTP://", "www.",
        "a\nwww.b\nc", "xhttp://y", "https://", "HTTPS://A WWW.B",
        "**bold** *it* _u_ [t](u)", "***x** **a** b**c", "*a* **b** *c", "[x](u) [y](v) [z](w) []()",
        "_a_ b_c_ __ _", "line1\n**b**\n[t](u)", "no markers", "*", "**", "[", "[](", "[](",
        "  abcdef  ", "abcdef", "ab cd ab", "中 ab 中", "é\u3000ab", "ab\ncd", "abcabc", "\u00a0ab\u3000",
        "中🙂ab中", "ab中cd", "a\u00a0b",
    ]
    rows = [{"text": text, "id": i} for i, text in enumerate(texts)]
    cases = [
        ("line-remover", LineRemover(["", "drop", " x "]), ["--pattern", "", "--pattern", "drop", "--pattern", " x "]),
        ("line-remover", LineRemover([]), []),
        ("quotation-remover", QuotationRemover(), []),
        ("url-remover", UrlRemover(), []),
        ("markdown-remover", MarkdownRemover(), []),
        ("newline-normalizer", NewlineNormalizer(), []),
        ("fasttext-label", FastTextLabelModifier("__label__pos"), ["--label", "__label__pos"]),
        ("fasttext-label", FastTextLabelModifier(""), ["--label", ""]),
        ("slicer", Slicer(), []),
        ("slicer", Slicer(2, 5), ["--left-index", "2", "--right-index", "5"]),
        ("slicer", Slicer(-3), ["--left-index", "-3"]),
        ("slicer", Slicer(right=-2), ["--right-index", "-2"]),
        ("slicer", Slicer(1, 100), ["--left-index", "1", "--right-index", "100"]),
        ("slicer", Slicer(3, 3), ["--left-index", "3", "--right-index", "3"]),
        ("slicer", Slicer("ab", "cd"), ["--left-text", "ab", "--right-text", "cd"]),
        ("slicer", Slicer("ab", "cd", include_left=False), ["--left-text", "ab", "--right-text", "cd", "--exclude-left"]),
        ("slicer", Slicer("ab", "cd", include_right=False), ["--left-text", "ab", "--right-text", "cd", "--exclude-right"]),
        ("slicer", Slicer("zz"), ["--left-text", "zz"]),
        ("slicer", Slicer("a", "z", strip=False), ["--left-text", "a", "--right-text", "z", "--no-strip"]),
        ("slicer", Slicer("中", "中"), ["--left-text", "中", "--right-text", "中"]),
    ]
    for name, modifier, args in cases:
        expected = [modifier.modify_document(text) for text in texts]
        result = subprocess.run([sys.argv[1], "modify", "--modifier", name, *args, "--output-field", "text"],
                                input=encode(rows), capture_output=True, text=True, encoding="utf-8")
        assert result.returncode == 0, (name, args, result.stderr)
        got = [record["text"] for record in records(result.stdout)]
        assert got == expected, (name, args, [(i, a, b) for i, (a, b) in enumerate(zip(got, expected)) if a != b][:5])

    chain = [MarkdownRemover().modify_document(UrlRemover().modify_document(text)) for text in texts]
    result = subprocess.run([sys.argv[1], "modify", "--modifier", "url-remover", "--modifier", "markdown-remover",
                             "--result-field", "out", "--output-field", "text", "--output-field", "out"],
                            input=encode(rows), capture_output=True, text=True, encoding="utf-8")
    assert result.returncode == 0, result.stderr
    assert [(record["text"], record["out"]) for record in records(result.stdout)] == list(zip(texts, chain)), result.stdout

    boilerplate_texts = [
        "clean document", "", "\n\n", "privacy policy", "privacy policy\n\nterms of use",
        "head\n\nprivacy policy", "privacy policy\n\nbody\n\nterms of use",
        "a\n\nprivacy policy\n\nb\n\nc\n\nd", "a\n\nb\n\nprivacy policy\n\nc\n\nd",
        "PRIVACY POLICY\n\nBody", "  terms of use  \n\nbody", "body\n\nTerms Of Use",
        "pre\nlorem ipsum\npost\n\nbody", "lorem ipsum\n\nbody", "LOREM IPSUM",
        "lo\u0301rem ipsum", "body\n\n\u4e2d\u6587 privacy policy",
        "cookie policy\n\nbody\n\nuses cookies\n\nmore", "uses cookies\n\na\n\nb\n\nc\n\nd\n\nuse cookies",
        "keep\n\nme\n\nplease", "use of cookies\n\nmiddle\n\nuse cookies\n\nend",
        "a\n\nb", "\n\nprivacy policy\n\n\n\nbody\n\n", "x\n\ny\n\nz\n\nw\n\nv",
    ]
    boilerplate_rows = [{"text": text, "id": i} for i, text in enumerate(boilerplate_texts)]
    expected = [BoilerPlateStringModifier().modify_document(text) for text in boilerplate_texts]
    result = subprocess.run([sys.argv[1], "modify", "--modifier", "boilerplate-string", "--output-field", "text"],
                            input=encode(boilerplate_rows), capture_output=True, text=True, encoding="utf-8")
    assert result.returncode == 0, result.stderr
    got = [record["text"] for record in records(result.stdout)]
    assert got == expected, [(i, a, b) for i, (a, b) in enumerate(zip(got, expected)) if a != b][:5]


def compare_histogram():
    documents = ["a", "ab", "abc", " ", "  ac  ", "\x1cac\x1f", "\u4e2d\u6587x", "a\xa0c",
                 "\u4e2d", "\t cd\n", "ac" * 5, "\x1c\x1d", "\xe9\u4e2d", "xx", "\u4e2d\u6587"]
    rows = [{"text": text, "id": i} for i, text in enumerate(documents)]
    with tempfile.TemporaryDirectory() as tmp:
        directory = Path(tmp)
        lang_dir = directory / "histograms" / "checkpoint" / "edunov" / "cc60_multilingual" / "clean_hists"
        lang_dir.mkdir(parents=True)
        # Each line contributes only its first character; "]" stops the read.
        (lang_dir / "en").write_text("ac \nq\n]tail\nz\n", encoding="utf-8")
        (lang_dir / "zz").write_text("\u4e2d\u6587\nx\n", encoding="utf-8")
        compare("histogram", HistogramFilter("en", cache_dir=tmp), rows, "--cache-dir", tmp)
        compare("histogram", HistogramFilter("zz", 0.5, cache_dir=tmp), rows,
                "--lang", "zz", "--threshold", "0.5", "--cache-dir", tmp)
        result = cli("--filter", "histogram", "--lang", "missing", "--cache-dir", tmp, input_data=encode(rows))
        assert result.returncode == 2 and not result.stdout and "FileNotFoundError" in result.stderr, result
        for options in (["--filter", "histogram", "--cache-dir", tmp, "--min", "1"],
                        ["--filter", "histogram", "--cache-dir", tmp, "--threshold", "x"],
                        ["--filter", "word-count", "--cache-dir", tmp],
                        ["--filter", "tokenizer-fertility"],
                        ["--filter", "comment-ratio"],
                        ["--filter", "fasttext-quality"],
                        ["--filter", "fasttext-lang-id"]):
            result = cli(*options, input_data=encode(rows))
            assert result.returncode == 2 and not result.stdout, options


def compare_source_ref():
    refs = [
        {"path": None, "member": None, "byte_offset": None, "byte_size": None},
        {"path": "a.tar", "member": "a.json", "byte_offset": 0, "byte_size": 1024},
        {"path": "a b/c\u4e2d.d", "member": None, "byte_offset": -3, "byte_size": 2**40},
        {"path": "", "member": "", "byte_offset": 0, "byte_size": 0},
        {"path": "x", "member": "y", "byte_offset": 5, "byte_size": 6, "frame_index": 0},
        {"path": None, "member": None, "byte_offset": None, "byte_size": None, "frame_index": 99},
        {"path": "q\u00a0\"\\\n", "member": "\U0001f600", "byte_offset": 7, "byte_size": 8},
    ]
    rows = []
    expected_build = []
    for ref in refs:
        frame = ref.get("frame_index")
        expected_build.append(build_source_ref(
            ref["path"], ref["member"], ref["byte_offset"], ref["byte_size"], frame))
        row = {key: ref.get(key) for key in ("path", "member", "byte_offset", "byte_size", "frame_index")}
        rows.append(row)
    result = subprocess.run([sys.argv[2], "source-ref-build"], input=encode(rows),
                            capture_output=True, text=True, encoding="utf-8")
    assert result.returncode == 0, result.stderr
    got = [record["ref"] for record in records(result.stdout)]
    assert got == expected_build, [(a, b) for a, b in zip(got, expected_build) if a != b][:3]

    # Round-trip: parse(build(ref)) must reproduce the locator; empty string is all-null.
    parse_inputs = [{"ref": text} for text in expected_build] + [{"ref": ""}]
    result = subprocess.run([sys.argv[2], "source-ref-parse"], input=encode(parse_inputs),
                            capture_output=True, text=True, encoding="utf-8")
    assert result.returncode == 0, result.stderr
    for record, source in zip(records(result.stdout), parse_inputs):
        expected = parse_source_ref(source["ref"])
        got_parsed = {key: record[key] for key in ("path", "member", "byte_offset", "byte_size", "frame_index")}
        assert got_parsed == expected, (source["ref"], got_parsed, expected)

    # int() coercion accepts Unicode decimal digits (category Nd): fullwidth "１２" -> 12.
    fullwidth = [{"ref": json.dumps({"path": "a", "byte_offset": "１２"})}]
    result = subprocess.run([sys.argv[2], "source-ref-parse"], input=encode(fullwidth),
                            capture_output=True, text=True, encoding="utf-8")
    assert result.returncode == 0, result.stderr
    (record,) = records(result.stdout)
    assert record["byte_offset"] == 12, record

    # Non-object JSON must raise like the upstream TypeError.
    result = subprocess.run([sys.argv[2], "source-ref-parse"], input=encode([{"ref": "[1, 2]"}]),
                            capture_output=True, text=True, encoding="utf-8")
    assert result.returncode != 0 and "source_ref must decode to a JSON object" in result.stderr, result

    # A whitespace-only string is not the None/NaN/"" locator upstream: json.loads
    # raises "Expecting value".
    result = subprocess.run([sys.argv[2], "source-ref-parse"], input=encode([{"ref": " "}]),
                            capture_output=True, text=True, encoding="utf-8")
    assert result.returncode != 0 and "Expecting value: line 1 column 1 (char 0)" in result.stderr, result


def compare_judge():
    scores = [0, 1, 0.5, -1, 1.0, "good", "bad", "1", True, False, None, [1, 2], [], {"x": 1}]
    expected_values = [0, 1, 0.5, 2, "good", "oo", "1", True, None, [0, 1], [1, 2], {"x": 1}, {"x": 2}]
    operators = ["eq", "ne", "gt", "gte", "lt", "lte", "in", "not_in"]
    rows = []
    expected = []
    for score in scores:
        for expected_value in expected_values:
            for operator in operators:
                judge_result = {"quality": {"score": score, "note": "x"}}
                rows.append({"judge_result": judge_result, "score_name": "quality",
                             "operator": operator, "expected": expected_value})
                expected.append(_keep_judge_score(judge_result, score_name="quality",
                                                  operator=operator, expected=expected_value))
    # Missing-key and non-container shapes must all be False.
    for judge_result in ({}, {"quality": {}}, {"quality": 5}, {"quality": None}, [1], None, "x", 3):
        for operator in operators:
            rows.append({"judge_result": judge_result, "score_name": "quality",
                         "operator": operator, "expected": 1})
            expected.append(_keep_judge_score(judge_result, score_name="quality",
                                              operator=operator, expected=1))

    result = subprocess.run([sys.argv[2], "judge"], input=encode(rows),
                            capture_output=True, text=True, encoding="utf-8")
    assert result.returncode == 0, result.stderr
    got = [record["keep"] for record in records(result.stdout)]
    assert got == expected, [(i, rows[i], a, b) for i, (a, b) in enumerate(zip(got, expected)) if a != b][:5]

    for operator in ("==", "contains"):
        result = subprocess.run([sys.argv[2], "judge"], input=encode(
            [{"judge_result": {"q": {"score": 1}}, "score_name": "q", "operator": operator, "expected": 1}]),
            capture_output=True, text=True, encoding="utf-8")
        assert result.returncode != 0 and "Unsupported filter operator" in result.stderr, (operator, result)


def compare_video_tasks():
    # Differential parity for the pure video container logic (tasks/video.py): ClipStats.combine,
    # Video.fraction/weight/has_metadata.
    import numpy
    import pathlib as pathlib_module

    globals()["np"] = numpy
    globals()["npt"] = numpy.typing
    globals()["pathlib"] = pathlib_module
    load_definitions(package_root / "tasks" / "video.py",
                     "Clip", "ClipStats", "VideoMetadata", "Video")

    zero_stats = {"num_filtered_by_motion": 0, "num_filtered_by_aesthetic": 0, "num_passed": 0,
                  "num_transcoded": 0, "num_with_embeddings": 0, "num_with_caption": 0,
                  "num_with_webp": 0, "total_clip_duration": 0.0, "max_clip_duration": 0.0}
    full_metadata = {"size": 100, "height": 1920, "width": 1080, "framerate": 30.0,
                     "num_frames": 900, "duration": 600.0, "video_codec": "h264"}
    rows = [
        {"num_total_clips": 0, "clip_count": 0, "filtered_clip_count": 0,
         "size": None, "duration": None, "height": None, "width": None, "framerate": None,
         "num_frames": None, "video_codec": None, "stats": []},
        {"num_total_clips": 4, "clip_count": 1, "filtered_clip_count": 1,
         "size": None, "duration": 600.0, "height": None, "width": None, "framerate": None,
         "num_frames": None, "video_codec": None,
         "stats": [zero_stats, {**zero_stats, "num_passed": 2, "num_with_webp": 1,
                                "total_clip_duration": 3.5, "max_clip_duration": 2.0}]},
        {"num_total_clips": 3, "clip_count": 1, "filtered_clip_count": 0,
         "size": 100, "duration": None, "height": None, "width": None, "framerate": None,
         "num_frames": None, "video_codec": None, "stats": []},
        {"num_total_clips": 3, "clip_count": 2, "filtered_clip_count": 1,
         "size": 100, "duration": 300.0, "height": 1920, "width": 1080, "framerate": 30.0,
         "num_frames": 900, "video_codec": "h264", "stats": [zero_stats]},
        # has_metadata uses truthiness: a zero framerate counts as missing
        {"num_total_clips": 2, "clip_count": 2, "filtered_clip_count": 0,
         "size": 100, "duration": 1.5, "height": 1920, "width": 1080, "framerate": 0.0,
         "num_frames": 45, "video_codec": "h264",
         "stats": [{**zero_stats, "num_filtered_by_motion": 1, "num_filtered_by_aesthetic": 2,
                    "num_transcoded": 3, "num_with_embeddings": 4, "num_with_caption": 5,
                    "num_with_webp": 6, "total_clip_duration": 10.25, "max_clip_duration": 4.5},
                   {**zero_stats, "num_passed": 7, "total_clip_duration": 1.25,
                    "max_clip_duration": 9.5}]},
    ]
    def _make_clip(i):
        return Clip(uuid=uuid.UUID(int=i), source_video="input.mp4", span=(0.0, 1.0))  # noqa: F821

    result = subprocess.run([sys.argv[2], "video"], input=encode(rows),
                            capture_output=True, text=True, encoding="utf-8")
    assert result.returncode == 0, result.stderr
    for row, record in zip(rows, records(result.stdout)):
        video = Video(  # noqa: F821 - injected by load_definitions into globals()
            input_video=pathlib_module.Path("input.mp4"),
            metadata=VideoMetadata(size=row["size"], height=row["height"], width=row["width"],  # noqa: F821
                                   framerate=row["framerate"], num_frames=row["num_frames"],
                                   duration=row["duration"], video_codec=row["video_codec"]),
            clips=[_make_clip(i) for i in range(row["clip_count"])],
            filtered_clips=[_make_clip(i) for i in range(row["filtered_clip_count"])],
            num_total_clips=row["num_total_clips"])
        assert record["fraction"] == repr(video.fraction), (row, record)
        try:
            expected_weight = video.weight
            assert record["weight"] == expected_weight, (row, record, expected_weight)
            assert record["weight_error"] == "", (row, record)
        except ValueError as error:
            assert record["weight"] is None, (row, record)
            assert record["weight_error"] == str(error), (row, record, str(error))
        assert record["has_metadata"] == video.has_metadata(), (row, record)
        stats = ClipStats()  # noqa: F821
        for fields in row["stats"]:
            stats.combine(ClipStats(**fields))  # noqa: F821
        assert record["stats"] == {**vars(stats)}, (row, record, vars(stats))


def compare_utils():
    hash_cases = [
        ([], ""), ([], "seed"), (["a"], ""), (["b", "a", "b"], "s"),
        (["", "", "x"], "|"), (["中文", "é"], "🙂"), (["a" * 1000, "b"], "long"),
    ]
    rows = [{"inputs": inputs, "seed": seed} for inputs, seed in hash_cases]
    result = subprocess.run([sys.argv[2], "hash"], input=encode(rows),
                            capture_output=True, text=True, encoding="utf-8")
    assert result.returncode == 0, result.stderr
    got = [record["hash"] for record in records(result.stdout)]
    expected = [get_deterministic_hash(list(inputs), seed) for inputs, seed in hash_cases]
    assert got == expected, [(a, b) for a, b in zip(got, expected) if a != b][:3]

    items_cases = [
        ([], 3), (["a"], 3), (["a", "b", "c", "d", "e"], 2), (["a", "b", "c", "d", "e"], 3),
        (["a", "b", "c", "d", "e"], 5), (["a", "b", "c", "d", "e"], 7), (["x"] * 10, 4),
        (["x"] * 10, 1), (["x"] * 10, 10),
    ]
    for op, upstream in (("split-chunks", lambda items, n: list(split_by_chunk_size(items, n))),
                         ("n-chunks", lambda items, n: list(split_into_n_chunks(items, n)))):
        rows = [{"op": op, "items": items, "n": n} for items, n in items_cases]
        result = subprocess.run([sys.argv[2], "file-utils"], input=encode(rows),
                                capture_output=True, text=True, encoding="utf-8")
        assert result.returncode == 0, (op, result.stderr)
        got = [record["groups"] for record in records(result.stdout)]
        expected = [upstream(list(items), n) for items, n in items_cases]
        assert got == expected, (op, [(a, b) for a, b in zip(got, expected) if a != b][:2])
    rows = [{"op": "pairwise", "items": items, "n": 0} for items, _ in items_cases]
    result = subprocess.run([sys.argv[2], "file-utils"], input=encode(rows),
                            capture_output=True, text=True, encoding="utf-8")
    got = [record["groups"] for record in records(result.stdout)]
    expected = [[list(pair) for pair in pairwise(list(items))] for items, _ in items_cases]
    assert got == expected, result.stdout

    file_cases = [
        "data/file.jsonl", "/abs/path/FILE.JSONL", "plain.jsonl", "./local/x.parquet",
        "s3://bucket/dir/File.jsonl", "s3://bucket/dir/", "gs://b/a/b/c.JSON", "file.json",
        "/root/", "a/b/c.d.e.jsonl", "s3://onlykey",
    ]
    rows = [{"op": "dataset-name", "path": path, "directory": directory}
            for path in file_cases for directory in (False, True)]
    result = subprocess.run([sys.argv[2], "file-utils"], input=encode(rows),
                            capture_output=True, text=True, encoding="utf-8")
    assert result.returncode == 0, result.stderr
    got = [record["name"] for record in records(result.stdout)]
    expected = [infer_dataset_name_from_path(path, path_kind="directory" if directory else "file")
                for path in file_cases for directory in (False, True)]
    assert got == expected, [(r, a, b) for r, a, b in zip(rows, got, expected) if a != b][:3]

    parse_cases = ["100", "100 MB", "100M", "5kB", "5.4 kB", "1kiB", "1e6", "1e6 kB", "MB",
                   "123", "0", "", "2.5MiB", "3g", "4Ti", "p", "7B"]
    rows = [{"op": "parse-bytes", "size": size} for size in parse_cases]
    result = subprocess.run([sys.argv[2], "file-utils"], input=encode(rows),
                            capture_output=True, text=True, encoding="utf-8")
    assert result.returncode == 0, result.stderr
    got = [record["bytes"] for record in records(result.stdout)]
    expected = [parse_bytes_string_to_int(size) for size in parse_cases]
    assert got == expected, [(a, b) for a, b in zip(got, expected) if a != b][:3]
    for size in ("5 foos", "abc", "1qb"):
        try:
            parse_bytes_string_to_int(size)
            expected_ok = True
        except ValueError:
            expected_ok = False
        row = [{"op": "parse-bytes", "size": size}]
        result = subprocess.run([sys.argv[2], "file-utils"], input=encode(row),
                                capture_output=True, text=True, encoding="utf-8")
        assert (result.returncode == 0) == expected_ok, (size, result)
        if not expected_ok:
            assert "Could not interpret" in result.stderr, (size, result)

    ext_files = ["a.jsonl", "b.json", "c.parquet", "d.JSONL", "e.jsonl.gz", "f", ".jsonl"]
    ext_cases = [["jsonl"], ["json"], [".parquet"], ["jsonl", "json"], ["gz"], ["f"]]
    rows = [{"op": "filter-ext", "files": ext_files, "extensions": extensions}
            for extensions in ext_cases]
    result = subprocess.run([sys.argv[2], "file-utils"], input=encode(rows),
                            capture_output=True, text=True, encoding="utf-8")
    assert result.returncode == 0, result.stderr
    got = [record["files"] for record in records(result.stdout)]
    expected = [filter_files_by_extension(ext_files, extensions) for extensions in ext_cases]
    assert got == expected, result.stdout

    for filetype in ("parquet", "jsonl", "megatron"):
        rows = [{"op": "default-ext", "filetype": filetype}]
        result = subprocess.run([sys.argv[2], "file-utils"], input=encode(rows),
                                capture_output=True, text=True, encoding="utf-8")
        assert records(result.stdout)[0]["extensions"] == get_default_file_extensions(filetype)
    rows = [{"op": "default-ext", "filetype": "csv"}]
    result = subprocess.run([sys.argv[2], "file-utils"], input=encode(rows),
                            capture_output=True, text=True, encoding="utf-8")
    assert result.returncode != 0 and "Unsupported filetype: csv" in result.stderr, result


def compare_pipeline_backend():
    def load_nodes(path, names, extra=None):
        tree = ast.parse(Path(path).read_text())
        nodes = [node for node in tree.body
                 if (isinstance(node, (ast.FunctionDef, ast.ClassDef)) and node.name in names)
                 or (isinstance(node, ast.Assign)
                     and any(isinstance(target, ast.Name) and target.id in names for target in node.targets))]
        namespace = {"logger": logger, "dataclass": dataclass, "field": field, "Generic": Generic,
                     "TypeVar": TypeVar, "Any": Any, "ABC": ABC, "abstractmethod": abstractmethod,
                     "Path": Path, "itertools": itertools, "os": os, "hashlib": hashlib, "uuid": uuid,
                     "T": TypeVar("T"), "StagePerfStats": type("StagePerfStats", (), {})}
        if extra:
            namespace.update(extra)
        exec(compile(ast.Module(body=nodes, type_ignores=[]), str(path), "exec"), namespace)
        return namespace

    package = root.parents[1]

    # Stub ProcessingStage supporting Generic[X, Y] subscription like the upstream base.
    X = TypeVar("X")
    Y = TypeVar("Y")

    class ProcessingStage(Generic[X, Y]):
        is_source_stage = False
        is_sink_stage = False
        batch_size = None  # replaced with the upstream class attribute after Resources loads

        def __init__(self, name=""):
            self._name = name

        @property
        def name(self):
            return self._name

        def inputs(self):
            return [], []

        def outputs(self):
            return [], []

        def with_(self, **kwargs):
            return self

        def __repr__(self):
            return type(self).__name__

    ns = {"logger": logger, "dataclass": dataclass, "field": field, "Generic": Generic, "TypeVar": TypeVar,
          "Any": Any, "ABC": ABC, "abstractmethod": abstractmethod, "T": TypeVar("T"),
          "StagePerfStats": type("StagePerfStats", (), {})}
    ns["ProcessingStage"] = ProcessingStage
    resources_ns = load_nodes(package / "stages/resources.py", ["Resources"])
    resources_ns["_get_gpu_memory_gb"] = lambda: 24.0
    resources_ns["MIN_GPU_FRACTION"] = 0.1
    Resources = resources_ns["Resources"]
    # Mirror upstream class attributes so undecomposed composites inherit them.
    ProcessingStage.resources = Resources(cpus=1.0)
    ProcessingStage.batch_size = 1
    ns["Resources"] = Resources
    for name in ("requires_gpu",):
        if name in resources_ns:
            setattr(Resources, name, resources_ns[name])
    if not hasattr(Resources, "requires_gpu"):
        Resources.requires_gpu = property(lambda self: self.gpu_memory_gb > 0 or self.gpus > 0)

    base_ns = load_nodes(package / "stages/base.py", ["CompositeStage"],
                         extra={"ProcessingStage": ProcessingStage, "Resources": Resources,
                                "X": X, "Y": Y, "ABC": ABC, "abstractmethod": abstractmethod})
    CompositeStage = base_ns["CompositeStage"]
    ns["CompositeStage"] = CompositeStage

    task_ns = load_nodes(package / "tasks/tasks.py", ["Task"])
    Task = task_ns["Task"]
    ns["Task"] = Task
    sent_ns = load_nodes(package / "tasks/sentinels.py", ["SentinelTask", "EmptyTask", "NoneTask", "FailedTask"],
                         extra={"Task": Task})
    for name in ("SentinelTask", "EmptyTask", "NoneTask", "FailedTask"):
        ns[name] = sent_ns[name]
    EmptyTask, NoneTask, FailedTask = ns["EmptyTask"], ns["NoneTask"], ns["FailedTask"]

    pipe_ns = load_nodes(package / "pipeline/pipeline.py",
                         ["Pipeline", "assign_root_task_ids", "_append_input_requirements"])
    pipe_ns["EmptyTask"] = EmptyTask
    pipe_ns["CompositeStage"] = CompositeStage
    pipe_ns["ProcessingStage"] = ProcessingStage
    Pipeline = pipe_ns["Pipeline"]
    assign_root_task_ids = pipe_ns["assign_root_task_ids"]
    append_input_requirements = pipe_ns["_append_input_requirements"]

    backend_ns = load_nodes(package / "backends/base.py",
                            ["BaseStageAdapter", "_is_sentinel", "NodeInfo", "WorkerMetadata"])
    backend_ns["NoneTask"] = NoneTask
    backend_ns["FailedTask"] = FailedTask
    BaseStageAdapter = backend_ns["BaseStageAdapter"]

    slurm_ns = load_nodes(package / "backends/slurm_array.py",
                          ["SlurmArrayConfig", "slurm_array_shard_for_task", "filter_slurm_array_source_tasks",
                           "format_slurm_array_indices", "resolve_slurm_array_config",
                           "configure_slurm_array_source_filtering", "is_slurm_array_driver_process",
                           "SlurmArrayRetryPlan", "SlurmArrayRetrySubmission",
                           "build_slurm_array_retry_submissions",
                           "SLURM_ARRAY_ENABLED_ENV_VAR", "SLURM_ARRAY_SHARD_INDEX_ENV_VAR",
                           "SLURM_ARRAY_TOTAL_SHARDS_ENV_VAR", "SLURM_ARRAY_MINIMUM_SHARD_INDEX_ENV_VAR",
                           "SLURM_ARRAY_COMPLETION_MANIFEST_NAMESPACE", "SLURM_ARRAY_COMPLETION_DIRNAME",
                           "SLURM_ARRAY_RUN_CONFIG_FILENAME", "_TRUE_ENV_VALUES", "_FALSE_ENV_VALUES",
                           "_get_int_env_var", "_get_bool_env_var"])
    SlurmArrayConfig = slurm_ns["SlurmArrayConfig"]
    resolve_slurm_array_config = slurm_ns["resolve_slurm_array_config"]
    configure_slurm_array_source_filtering = slurm_ns["configure_slurm_array_source_filtering"]
    is_slurm_array_driver_process = slurm_ns["is_slurm_array_driver_process"]
    SlurmArrayRetryPlan = slurm_ns["SlurmArrayRetryPlan"]
    build_slurm_array_retry_submissions = slurm_ns["build_slurm_array_retry_submissions"]

    flushed = []

    def flush_resumability_deltas(per_task):
        flushed.extend(per_task)

    def completed_resumability_sources(ids):
        return set(completed_holder)

    completed_holder = []

    class FakeTask(Task):
        def __init__(self, det=None, kind="", task_id="", source_id=""):
            super().__init__(dataset_name="fake", data=None)
            self._det = det
            self.kind = kind
            self.task_id = task_id
            self._source_id = source_id

        @property
        def num_items(self):
            return 0

        def validate(self, *args, **kwargs):
            return True

        def get_deterministic_id(self):
            return self._det

    class FakeStage(ProcessingStage):
        def __init__(self, spec):
            super().__init__(spec.get("name", ""))
            self.is_source_stage = spec.get("source", False)
            self.is_sink_stage = spec.get("sink", False)
            cpus = float(spec.get("cpus", 1.0))
            gpus = float(spec.get("gpus", 0.0))
            gpu_gb = float(spec.get("gpu_gb", 0.0))
            self.resources = Resources(cpus=cpus, gpus=gpus, gpu_memory_gb=gpu_gb)
            self._batch_size = int(spec["batch"]) if "batch" in spec else None
            self._inputs = spec.get("inputs")
            self._outputs = spec.get("outputs")
            self._info_error = spec.get("info_error")

        @property
        def batch_size(self):
            return self._batch_size

        def inputs(self):
            if self._info_error:
                raise RuntimeError(self._info_error)
            value = self._inputs
            if value is None:
                return [], []
            if "map" in value:
                inner = value["map"].get("FakeTask", {})
                return {FakeTask: (list(inner.get("attrs", [])), list(inner.get("cols", [])))}
            return (value.get("attrs", []), value.get("cols", []))

        def outputs(self):
            if self._info_error:
                raise RuntimeError(self._info_error)
            value = self._outputs
            if value is None:
                return [], []
            return (value.get("attrs", []), value.get("cols", []))

    class FakeComposite(CompositeStage):
        def __init__(self, spec):
            super().__init__()
            self._spec_name = spec["name"]
            self.subs = [make_stage(item) for item in spec["composite"]]

        @property
        def name(self):
            return self._spec_name

        def decompose(self):
            return list(self.subs)

    def make_stage(spec):
        if "composite" in spec:
            return FakeComposite(spec)
        return FakeStage(spec)

    def make_task(item):
        kind = item.get("kind", "")
        if kind == "none":
            task = NoneTask()
        elif kind == "failed":
            task = FailedTask()
        else:
            return FakeTask(det=item.get("det"), kind=kind, task_id=item.get("id", ""),
                            source_id=item.get("sid", ""))
        task.task_id = item.get("id", "")
        task._source_id = item.get("sid", "")
        return task

    def run_cpp(rows):
        result = subprocess.run([sys.argv[2], "pipeline"], input=encode(rows),
                                capture_output=True, text=True, encoding="utf-8")
        assert result.returncode == 0, result.stderr
        return records(result.stdout)

    def run_assign_root(cases):
        rows = [{"op": "assign-root", "tasks": tasks} for tasks in cases]
        got = [record["ids"][0] for record in run_cpp(rows)]
        for tasks, ids in zip(cases, got):
            upstream_tasks = []
            for item in tasks:
                if item.get("kind") == "empty":
                    upstream_tasks.append(EmptyTask())
                else:
                    upstream_tasks.append(FakeTask(task_id=item.get("id", "")))
            assign_root_task_ids(upstream_tasks)
            assert ids == [task.task_id for task in upstream_tasks], (tasks, ids)

    run_assign_root([
        [],
        [{"kind": "empty"}],
        [{"kind": "empty"}, {"id": "keep"}, {}],
        [{}, {}, {}],
    ])

    def build_upstream(spec):
        pipeline = Pipeline(spec["name"], description=spec.get("description", ""))
        for stage_spec in spec["stages"]:
            pipeline.add_stage(make_stage(stage_spec))
        pipeline.build()
        return pipeline

    def with_cls(stage_spec):
        spec = dict(stage_spec)
        if "composite" in spec:
            spec["cls"] = "FakeComposite"
            spec["composite"] = [with_cls(item) for item in spec["composite"]]
        else:
            spec["cls"] = "FakeStage"
        return spec

    def run_build(spec):
        (record,) = run_cpp([dict(spec, op="build", stages=[with_cls(s) for s in spec["stages"]])])
        try:
            pipeline = build_upstream(spec)
        except (ValueError, TypeError) as error:
            assert "error" in record, (spec, record)
            message = record["error"]
            expected = str(error)
            assert message == expected or (message.startswith(expected.split(", got")[0])), (message, expected)
            return
        assert "error" not in record, (spec, record)
        names = [stage.name for stage in pipeline.stages]
        assert record["stages"][0] == names, (spec, record["stages"], names)
        sources = [stage.name for stage in pipeline.stages if stage.is_source_stage]
        sinks = [stage.name for stage in pipeline.stages if stage.is_sink_stage]
        assert record["source"] == sources[0] and record["sink"] == sinks[0], (spec, record)
        assert record["info"] == dict(pipeline.decomposition_info), (spec, record["info"])
        assert record["repr"] == repr(pipeline), (spec, record["repr"], repr(pipeline))
        assert record["describe"] == pipeline.describe(), (spec, record["describe"], pipeline.describe())

    run_build({"name": "empty-pipe", "stages": []})
    run_build({"name": "p", "description": "", "stages": [{"name": "a"}, {"name": "b"}]})
    run_build({"name": "p", "description": "demo", "stages": [
        {"name": "a", "source": True, "batch": 8},
        {"name": "b", "sink": True, "inputs": {"attrs": ["text"], "cols": []}},
    ]})
    run_build({"name": "p", "stages": [{"name": "a", "source": True}, {"name": "b", "source": True}]})
    run_build({"name": "p", "stages": [{"name": "a", "sink": True}, {"name": "b", "sink": True}]})
    run_build({"name": "p", "stages": [{"name": "rich", "cpus": 2.5, "gpus": 2, "gpu_gb": 24, "batch": 16,
                                        "inputs": {"map": {"FakeTask": {"attrs": ["x"], "cols": ["y"]}}},
                                        "outputs": {"attrs": ["s"], "cols": ["t"]}}]})
    run_build({"name": "p", "stages": [{"name": "rich", "cpus": 2.5, "gpu_gb": 24, "batch": 16,
                                        "inputs": {"map": {"FakeTask": {"attrs": ["x"], "cols": ["y"]}}},
                                        "outputs": {"attrs": ["s"], "cols": ["t"]}}]})
    run_build({"name": "p", "stages": [{"name": "rich", "cpus": 2.5, "gpus": 2, "batch": 16,
                                        "inputs": {"attrs": ["in_a"], "cols": ["in_c"]},
                                        "outputs": {"attrs": ["s"], "cols": ["t"]}}]})
    run_build({"name": "p", "stages": [{"name": "err", "info_error": "boom"}]})
    run_build({"name": "p", "stages": [{"name": "combo", "composite": [{"name": "c1"}, {"name": "c2"}]}]})
    run_build({"name": "p", "stages": [{"name": "solo", "composite": [{"name": "only"}]}]})
    run_build({"name": "p", "stages": [{"name": "outer", "composite": [
        {"name": "inner", "composite": [{"name": "i1"}, {"name": "i2"}]}]}]})

    def run_post_process(rows, stage):
        got = run_cpp([dict(row, op="post-process", stage=stage) for row in rows])
        for row, record in zip(rows, got):
            inputs = [make_task(item) for item in row["inputs"]]
            outputs = [make_task(item) for item in row["outputs"]]
            class Stage:
                is_source_stage = stage.get("source", False)

            adapter = SimpleNamespace(stage=Stage())
            BaseStageAdapter._post_process_task_ids(adapter, inputs, outputs)
            expected = [task.task_id for task in outputs]
            got_ids = record["task_ids"][0]
            if expected and all(task_id.startswith("r") for task_id in expected):
                assert all(value.startswith("r") and len(value) == 33
                           for value in got_ids), (row, record)
            else:
                assert got_ids == expected, (row, record["task_ids"], expected)

    run_post_process([
        {"stage_name": "s", "inputs": [{"id": "0_a"}], "outputs": [{"det": "x"}, {"det": None}]},
        {"stage_name": "s", "inputs": [{"id": "0_a"}], "outputs": [{}, {}, {}]},
        {"stage_name": "s", "inputs": [{"id": "0_a"}, {"id": "0_b"}],
         "outputs": [{"kind": "none"}, {"kind": "failed"}]},
        {"stage_name": "s", "inputs": [{"id": "0_a"}, {"id": "0_b"}], "outputs": [{}, {}]},
        {"stage_name": "s", "inputs": [{"id": "0_a"}, {"id": "0_b"}], "outputs": [{}]},
        {"stage_name": "s", "inputs": [], "outputs": [{}]},
    ], {"source": True})
    run_post_process([
        {"stage_name": "s", "inputs": [{"id": "0_a"}], "outputs": [{}, {}]},
        {"stage_name": "s", "inputs": [{"id": "0_a"}, {"id": "0_b"}], "outputs": [{}, {}]},
    ], {"source": False})

    def run_resumability(row, stage, completed):
        del flushed[:]
        completed_holder[:] = completed
        (record,) = run_cpp([dict(row, op="resumability", stage=stage, completed=completed)])
        inputs = [make_task(item) for item in row["inputs"]]
        outputs = [make_task(item) for item in row["outputs"]]
        global_holder = {}

        def flush(per_task):
            global_holder["events"] = list(per_task)

        BaseStageAdapter._apply_resumability_counters.__globals__["flush_resumability_deltas"] = flush
        BaseStageAdapter._source_counters.__globals__["completed_resumability_sources"] = completed_resumability_sources

        class Stage:
            is_source_stage = stage.get("source", False)
            is_sink_stage = stage.get("sink", False)

        adapter = SimpleNamespace(stage=Stage())
        adapter._source_counters = BaseStageAdapter._source_counters.__get__(adapter)
        survivors = BaseStageAdapter._apply_resumability_counters(adapter, inputs, outputs)
        assert record["task_ids"][0] == [task.task_id for task in outputs], (row, record)
        assert record["source_ids"][0] == [task._source_id for task in outputs], (row, record)
        assert record["events"] == [[task_id, sid, str(delta)]
                                    for task_id, sid, delta in global_holder.get("events", [])], (row, record)
        assert record["survivors"][0] == [task.task_id for task in survivors], (row, record)

    for stage, completed in (({"source": True}, []), ({"source": True}, ["b"]),
                             ({"source": False}, []), ({"source": False, "sink": True}, [])):
        run_resumability({"stage_name": "s",
                          "inputs": [{"id": "0_a", "sid": "a"}],
                          "outputs": [{"id": "a", "sid": ""}, {"kind": "none"}, {"kind": "failed"}]},
                         stage, completed)
    run_resumability({"stage_name": "s", "inputs": [{"id": "0_a", "sid": "a"}],
                      "outputs": [{"id": "a_0"}, {"id": "a_1"}, {"id": "a_2"}]},
                     {"source": False}, [])
    run_resumability({"stage_name": "s", "inputs": [{"id": "0_a", "sid": "a"}, {"id": "0_b", "sid": "b"}],
                      "outputs": [{"id": "a_0"}, {"kind": "none", "id": "b_0"}]},
                     {"source": False}, [])
    run_resumability({"stage_name": "s", "inputs": [{"id": "0_a", "sid": "a"}, {"id": "0_b", "sid": "b"}],
                      "outputs": [{"id": "a_0"}, {"id": "b_0"}, {"id": "extra"}]},
                     {"source": False}, [])
    run_resumability({"stage_name": "s", "inputs": [{"id": "0_a"}],
                      "outputs": [{"id": "a_0"}]},
                     {"source": False}, [])
    run_resumability({"stage_name": "s", "inputs": [{"id": "0_a", "sid": "a"}],
                      "outputs": []},
                     {"source": False}, [])

    def run_slurm(row):
        (record,) = run_cpp([dict(row, op="slurm")])
        for name in ("NEMO_CURATOR_SLURM_ARRAY_ENABLED", "NEMO_CURATOR_SLURM_ARRAY_SHARD_INDEX",
                     "NEMO_CURATOR_SLURM_ARRAY_TOTAL_SHARDS",
                     "NEMO_CURATOR_SLURM_ARRAY_MINIMUM_SHARD_INDEX", "SLURM_ARRAY_TASK_ID",
                     "SLURM_ARRAY_TASK_COUNT"):
            os.environ.pop(name, None)
        for name, value in row["env"]:
            os.environ[name] = value
        try:
            config = SlurmArrayConfig.from_env()
            error = None
        except ValueError as err:
            config, error = None, str(err)
        if error is not None:
            assert "error" in record and record["error"] == error, (row, record, error)
            return
        if config is None:
            assert "error" not in record, (row, record)
            assert record["config"] is None, (row, record)
            return
        tasks = [FakeTask(task_id=task_id) for task_id in row["task_ids"]]
        try:
            expected_shards = [slurm_ns["slurm_array_shard_for_task"](task, config) for task in tasks]
            filtered = slurm_ns["filter_slurm_array_source_tasks"](tasks, config, row["stage_name"])
            formatted = slurm_ns["format_slurm_array_indices"](row["indices"])
            error = None
        except (ValueError, TypeError) as err:
            expected_shards, filtered, formatted, error = None, None, None, str(err)
        if error is not None:
            assert "error" in record and record["error"] == error, (row, record, error)
            return
        assert "error" not in record, (row, record)
        assert record["config"] == {"shard_index": config.shard_index,
                                    "total_shards": config.total_shards,
                                    "minimum_shard_index": config.minimum_shard_index}, (row, record)
        assert [int(value) for value in record["shards"][0]] == expected_shards, (row, record, expected_shards)
        assert record["filtered"][0] == [task.task_id for task in filtered], (row, record)
        assert record["formatted"] == formatted, (row, record)

    slurm_rows = [
        {"env": [], "task_ids": [], "indices": [], "stage_name": "src"},
        {"env": [["NEMO_CURATOR_SLURM_ARRAY_ENABLED", "0"]], "task_ids": [], "indices": [0], "stage_name": "s"},
        {"env": [["NEMO_CURATOR_SLURM_ARRAY_ENABLED", "yes"],
                 ["NEMO_CURATOR_SLURM_ARRAY_SHARD_INDEX", "1"],
                 ["NEMO_CURATOR_SLURM_ARRAY_TOTAL_SHARDS", "4"]],
         "task_ids": ["0_a", "0_b", "0_c"], "indices": [0, 1, 2, 3, 5, 7, 8, 9], "stage_name": "src"},
        {"env": [["SLURM_ARRAY_TASK_ID", "2"], ["SLURM_ARRAY_TASK_COUNT", "5"]],
         "task_ids": ["0_x", "0_y"], "indices": [3], "stage_name": "src"},
        {"env": [["SLURM_ARRAY_TASK_ID", "2"], ["SLURM_ARRAY_TASK_COUNT", "5"],
                 ["NEMO_CURATOR_SLURM_ARRAY_MINIMUM_SHARD_INDEX", "10"]],
         "task_ids": ["0_x", "0_y", "0_z"], "indices": [10, 11, 12, 14], "stage_name": "src"},
        {"env": [["NEMO_CURATOR_SLURM_ARRAY_ENABLED", "maybe"]], "task_ids": [], "indices": [], "stage_name": "s"},
        {"env": [["NEMO_CURATOR_SLURM_ARRAY_ENABLED", "1"],
                 ["NEMO_CURATOR_SLURM_ARRAY_SHARD_INDEX", "x"]],
         "task_ids": [], "indices": [], "stage_name": "s"},
        {"env": [["NEMO_CURATOR_SLURM_ARRAY_ENABLED", "true"],
                 ["NEMO_CURATOR_SLURM_ARRAY_SHARD_INDEX", "0"],
                 ["NEMO_CURATOR_SLURM_ARRAY_TOTAL_SHARDS", "1"]],
         "task_ids": ["rabc"], "indices": [], "stage_name": "bad"},
    ]
    for row in slurm_rows:
        run_slurm(row)

    warnings = []

    class CaptureLogger:
        def info(self, *args):
            pass

        def warning(self, *args):
            warnings.append(args[0].format(*args[1:]))

    # resolve_slurm_array_config logs the out-of-range shard warning through the module logger;
    # slurm_ns is the exec globals dict, so replacing "logger" redirects it.
    slurm_ns["logger"] = CaptureLogger()

    def run_slurm_resolve(row):
        (record,) = run_cpp([dict(row, op="slurm-resolve")])
        for name in ("NEMO_CURATOR_SLURM_ARRAY_ENABLED", "NEMO_CURATOR_SLURM_ARRAY_SHARD_INDEX",
                     "NEMO_CURATOR_SLURM_ARRAY_TOTAL_SHARDS",
                     "NEMO_CURATOR_SLURM_ARRAY_MINIMUM_SHARD_INDEX", "SLURM_ARRAY_TASK_ID",
                     "SLURM_ARRAY_TASK_COUNT", "SLURM_NODEID"):
            os.environ.pop(name, None)
        for name, value in row["env"]:
            os.environ[name] = value
        if "configure" in row:
            configure_slurm_array_source_filtering(*row["configure"])
        del warnings[:]
        try:
            config = resolve_slurm_array_config(row["is_source"])
            error = None
        except ValueError as err:
            config, error = None, str(err)
        driver = is_slurm_array_driver_process()
        if error is not None:
            assert "error" in record and record["error"] == error, (row, record, error)
            return
        assert "error" not in record, (row, record)
        assert record["warning"] == (warnings[0] if warnings else ""), (row, record, warnings)
        if config is None:
            assert record["config"] is None, (row, record)
        else:
            assert record["config"] == {"shard_index": config.shard_index,
                                        "total_shards": config.total_shards,
                                        "minimum_shard_index": config.minimum_shard_index}, (row, record)
        assert record["driver"] == driver, (row, record, driver)

    resolve_rows = [
        {"env": [], "is_source": True},
        {"env": [], "is_source": False},
        {"env": [["SLURM_ARRAY_TASK_ID", "2"], ["SLURM_ARRAY_TASK_COUNT", "5"]],
         "is_source": True},
        {"env": [["SLURM_ARRAY_TASK_ID", "2"], ["SLURM_ARRAY_TASK_COUNT", "5"],
                 ["NEMO_CURATOR_SLURM_ARRAY_MINIMUM_SHARD_INDEX", "10"]],
         "is_source": True},
        {"env": [["SLURM_ARRAY_TASK_ID", "7"], ["SLURM_ARRAY_TASK_COUNT", "5"]],
         "is_source": True},
        {"env": [["NEMO_CURATOR_SLURM_ARRAY_ENABLED", "1"], ["SLURM_ARRAY_TASK_ID", "-1"],
                 ["SLURM_ARRAY_TASK_COUNT", "5"]],
         "is_source": True},
        {"env": [["SLURM_ARRAY_TASK_ID", "1"], ["SLURM_ARRAY_TASK_COUNT", "0"]],
         "is_source": True},
        {"env": [["SLURM_ARRAY_TASK_ID", "1"], ["SLURM_ARRAY_TASK_COUNT", "5"],
                 ["NEMO_CURATOR_SLURM_ARRAY_MINIMUM_SHARD_INDEX", "-1"]],
         "is_source": True},
        {"env": [["SLURM_ARRAY_TASK_ID", "1_0"], ["SLURM_ARRAY_TASK_COUNT", "5"]],
         "is_source": True},
        {"env": [["SLURM_ARRAY_TASK_ID", "1__0"], ["SLURM_ARRAY_TASK_COUNT", "5"]],
         "is_source": True},
        {"env": [["SLURM_NODEID", "1"], ["SLURM_ARRAY_TASK_ID", "0"],
                 ["SLURM_ARRAY_TASK_COUNT", "2"]],
         "is_source": True},
        {"env": [["SLURM_NODEID", "0"], ["SLURM_ARRAY_TASK_ID", "0"],
                 ["SLURM_ARRAY_TASK_COUNT", "2"]],
         "is_source": True},
        {"env": [], "is_source": True, "configure": [3, 8, 0]},
        {"env": [["SLURM_ARRAY_TASK_ID", "0"], ["SLURM_ARRAY_TASK_COUNT", "2"]],
         "is_source": False},
    ]
    for row in resolve_rows:
        run_slurm_resolve(row)

    def run_slurm_retry(row):
        (record,) = run_cpp([dict(row, op="slurm-retry")])
        plan = SlurmArrayRetryPlan(shard_indices=tuple(row["indices"]),
                                   total_shards=int(row["total"]), minimum_shard_index=int(row["minimum"]))
        try:
            submissions = build_slurm_array_retry_submissions(plan, row["max"])
            error = None
        except (ValueError, TypeError) as err:
            submissions, error = None, str(err)
        if error is not None:
            assert "error" in record and record["error"] == error, (row, record, error)
            return
        assert "error" not in record, (row, record)
        expected = [f"{submission.shard_index_offset}:"
                    f"{','.join(str(index) for index in submission.array_indices)}"
                    for submission in submissions]
        assert record["submissions"][0] == expected, (row, record, expected)

    retry_rows = [
        {"indices": [0, 1, 2, 3, 5, 7, 8, 9], "total": "4", "minimum": "0", "max": None},
        {"indices": [0, 2, 4, 5, 7], "total": "8", "minimum": "0", "max": 3},
        {"indices": [10, 11, 12, 14], "total": "5", "minimum": "10", "max": 2},
        {"indices": [], "total": "0", "minimum": "0", "max": None},
        {"indices": [], "total": "0", "minimum": "0", "max": 2},
        {"indices": [1], "total": "1", "minimum": "0", "max": 0},
        {"indices": [-1], "total": "1", "minimum": "0", "max": None},
        {"indices": [3, 1], "total": "4", "minimum": "0", "max": None},
    ]
    for row in retry_rows:
        run_slurm_retry(row)


def compare_portable_backends():
    """Differential parity for the portable pure logic of backends/utils.py,
    backends/ray_actor_pool/{utils,executor}.py, backends/ray_data/{utils,diagnostics}.py and
    backends/internal/raft/ray_comms.py."""
    import types
    from copy import deepcopy
    from collections.abc import Mapping
    from enum import Enum
    import numpy as np

    package = root.parents[1]

    def run_cpp(rows):
        result = subprocess.run([sys.argv[2], "pipeline"], input=encode(rows),
                                capture_output=True, text=True, encoding="utf-8")
        assert result.returncode == 0, result.stderr
        return records(result.stdout)

    class StrEnum(str, Enum):
        pass

    def load_nodes(path, names, extra=None):
        tree = ast.parse(Path(path).read_text())
        nodes = [node for node in tree.body
                 if (isinstance(node, (ast.FunctionDef, ast.ClassDef)) and node.name in names)
                 or (isinstance(node, ast.Assign)
                     and any(isinstance(target, ast.Name) and target.id in names
                             for target in node.targets))]
        namespace = {"logger": logger, "dataclass": dataclass, "field": field, "Generic": Generic,
                     "TypeVar": TypeVar, "Any": Any, "ABC": ABC, "abstractmethod": abstractmethod,
                     "Path": Path, "itertools": itertools, "os": os, "hashlib": hashlib,
                     "uuid": uuid, "T": TypeVar, "StagePerfStats": type("StagePerfStats", (), {})}
        if extra:
            namespace.update(extra)
        exec(compile(ast.Module(body=nodes, type_ignores=[]), str(path), "exec"), namespace)
        return namespace

    def decode_error(value):
        if isinstance(value, str) and value.startswith("\x01ERR "):
            return value[len("\x01ERR "):]
        return None

    backend_utils_ns = load_nodes(
        package / "backends" / "utils.py",
        ["merge_executor_configs", "warn_on_env_var_override", "get_configured_actor_pool_sizing_keys",
         "validate_num_workers_per_node", "get_num_workers_for_nodes", "RayStageSpecKeys",
         "ACTOR_POOL_SIZING_KEYS"],
        extra={"deepcopy": deepcopy, "Mapping": Mapping, "Enum": Enum, "math": math, "logger": logger})
    merge_executor_configs = backend_utils_ns["merge_executor_configs"]
    warn_on_env_var_override = backend_utils_ns["warn_on_env_var_override"]
    get_configured_actor_pool_sizing_keys = backend_utils_ns["get_configured_actor_pool_sizing_keys"]
    validate_num_workers_per_node = backend_utils_ns["validate_num_workers_per_node"]
    get_num_workers_for_nodes = backend_utils_ns["get_num_workers_for_nodes"]

    def run_backend_utils(row):
        (record,) = run_cpp([dict(row, op="backend-utils")])
        expected = merge_executor_configs(row["base"], row["override"])
        assert decode_error(record["merged"]) is None and record["merged"] == expected, (row, record)
        existing_env = (row["existing"] or {}).get("runtime_env", {}).get("env_vars", {})
        merged_env = (row["merged_cfg"] or {}).get("runtime_env", {}).get("env_vars", {})
        expected_keys = sorted(
            key for key in existing_env.keys() & merged_env.keys()
            if existing_env[key] != merged_env[key]) if existing_env and merged_env else []
        captured = []
        original_warning = logger.warning
        logger.warning = lambda *args: captured.append(args[0] % args[1:])
        try:
            warn_on_env_var_override(row["existing"], row["merged_cfg"])
        finally:
            logger.warning = original_warning
        assert record["env_keys"] == expected_keys, (row, record, expected_keys)
        assert record["env_warning"] == (captured[0] if captured else ""), (row, record, captured)
        expected_sizing = get_configured_actor_pool_sizing_keys(dict.fromkeys(row["spec_keys"]))
        assert record["sizing_keys"] == expected_sizing, (row, record, expected_sizing)

    backend_utils_rows = [
        {"base": None, "override": None, "existing": None, "merged_cfg": None, "spec_keys": []},
        {"base": {"a": 1}, "override": None, "existing": None, "merged_cfg": None, "spec_keys": []},
        {"base": None, "override": {"a": 1}, "existing": None, "merged_cfg": None,
         "spec_keys": ["max_workers", "min_workers"]},
        {"base": {"runtime_env": {"env_vars": {"A": "1", "B": "2"}, "pip": ["p"]}},
         "override": {"runtime_env": {"env_vars": {"B": "3", "C": "4"}}},
         "existing": None, "merged_cfg": None, "spec_keys": ["initial_workers", "is_actor_stage"]},
        {"base": {"x": {}}, "override": {"x": 1}, "existing": None, "merged_cfg": None, "spec_keys": []},
        {"base": {"x": 5}, "override": {"x": {"y": 1}}, "existing": None, "merged_cfg": None,
         "spec_keys": []},
        {"base": None, "override": None,
         "existing": {"runtime_env": {"env_vars": {"A": "1", "B": "2"}}},
         "merged_cfg": {"runtime_env": {"env_vars": {"A": "9", "B": "2", "C": "3"}}}, "spec_keys": []},
        {"base": None, "override": None,
         "existing": {"runtime_env": {"env_vars": {"A": "1"}}},
         "merged_cfg": {"runtime_env": {"env_vars": {"A": "1"}}}, "spec_keys": []},
        {"base": None, "override": None, "existing": {"runtime_env": {"env_vars": {}}},
         "merged_cfg": {"runtime_env": {"env_vars": {"A": "1"}}}, "spec_keys": []},
        {"base": None, "override": None, "existing": {},
         "merged_cfg": {"runtime_env": {"env_vars": {"A": "1"}}}, "spec_keys": []},
        # Values compare with Python semantics: 1 vs 1.0, True vs 1, objects differing only
        # in key order, and equal arrays are not overrides; differing numbers, object
        # values, and reordered arrays are.
        {"base": None, "override": None,
         "existing": {"runtime_env": {"env_vars": {"N": 1, "B": True, "O": {"x": 1, "y": 2},
                                                 "A": [1, 2], "S": "same",
                                                 "P": 9007199254740992}}},
         "merged_cfg": {"runtime_env": {"env_vars": {"N": 1.0, "B": 1, "O": {"y": 2, "x": 1},
                                                     "A": [1, 2], "S": "same",
                                                     "P": 9007199254740992.0}}},
         "spec_keys": []},
        {"base": None, "override": None,
         "existing": {"runtime_env": {"env_vars": {"N": 1, "O": {"x": 1, "y": 2}, "A": [1, 2],
                                                 "Q'S": "a", "中": "x", "ZW\u200bSP": "a",
                                                 "P": 9007199254740993}}},
         "merged_cfg": {"runtime_env": {"env_vars": {"N": 2, "O": {"y": 2, "x": 3}, "A": [2, 1],
                                                     "Q'S": "b", "中": "x", "ZW\u200bSP": "b",
                                                     "P": 9007199254740992.0}}},
         "spec_keys": []},
    ]
    for row in backend_utils_rows:
        run_backend_utils(row)

    # ProcessingStage._validate_worker_sizing() is exercised through the upstream method; its
    # function-local import resolves against a stubbed nemo_curator.backends.utils module.
    globals()["get_configured_actor_pool_sizing_keys"] = get_configured_actor_pool_sizing_keys
    globals()["get_stage_num_workers_per_node"] = (
        lambda stage: validate_num_workers_per_node(stage.num_workers_per_node(), stage.name))
    for module_name in ("nemo_curator", "nemo_curator.backends"):
        sys.modules.setdefault(module_name, types.ModuleType(module_name))
    stub_utils = types.ModuleType("nemo_curator.backends.utils")
    stub_utils.get_configured_actor_pool_sizing_keys = get_configured_actor_pool_sizing_keys
    stub_utils.get_stage_num_workers_per_node = globals()["get_stage_num_workers_per_node"]
    sys.modules["nemo_curator.backends.utils"] = stub_utils
    load_definitions(package / "stages" / "base.py", "_validate_worker_sizing", owner="ProcessingStage")
    validate_worker_sizing_method = globals().pop("_validate_worker_sizing")

    class SizingStage:
        def __init__(self, name, num_workers, nwpn, spec_keys):
            self._name = name
            self._num_workers = num_workers
            self._nwpn = nwpn
            self._spec = dict.fromkeys(spec_keys, True)

        @property
        def name(self):
            return self._name

        def num_workers(self):
            return self._num_workers

        def num_workers_per_node(self):
            return self._nwpn

        def ray_stage_spec(self):
            return self._spec

    def run_worker_sizing(row):
        (record,) = run_cpp([dict(row, op="worker-sizing")])
        got = record["nwpn"]
        error = decode_error(got)
        try:
            expected = validate_num_workers_per_node(row["value"], row["stage_name"])
            expected_text = "None" if expected is None else repr(expected)
            assert error is None and got == expected_text, (row, record, expected_text)
        except (TypeError, ValueError) as err:
            assert error == str(err), (row, record, str(err))
        got = record["workers"]
        error = decode_error(got)
        try:
            expected_workers = get_num_workers_for_nodes(
                row["value"] if row["value"] is not None else 0.0, int(row["node_count"]),
                row["stage_name"])
            assert error is None and int(got) == expected_workers, (row, record, expected_workers)
        except ValueError as err:
            assert error == str(err), (row, record, str(err))
        stage = SizingStage(row["stage_name"], 2 if row["has_num_workers"] else None,
                            row["value"], row["spec_keys"])
        try:
            validate_worker_sizing_method(stage)
            expected_error = None
        except (TypeError, ValueError) as err:
            expected_error = str(err)
        assert (record["sizing_error"] == "") == (expected_error is None), (row, record)
        if expected_error is not None:
            assert record["sizing_error"] == expected_error, (row, record, expected_error)

    worker_sizing_rows = [
        {"value": 2.0, "node_count": "4", "stage_name": "s", "has_num_workers": False, "spec_keys": []},
        {"value": 0.5, "node_count": "3", "stage_name": "s", "has_num_workers": False, "spec_keys": []},
        {"value": 0.0, "node_count": "2", "stage_name": "s", "has_num_workers": False, "spec_keys": []},
        {"value": None, "node_count": "2", "stage_name": "s", "has_num_workers": False, "spec_keys": []},
        {"value": -1.5, "node_count": "2", "stage_name": "s", "has_num_workers": False, "spec_keys": []},
        {"value": 1e308, "node_count": "2", "stage_name": "s", "has_num_workers": False, "spec_keys": []},
        {"value": 2.0, "node_count": "4", "stage_name": "s", "has_num_workers": True, "spec_keys": []},
        {"value": None, "node_count": "4", "stage_name": "s", "has_num_workers": False,
         "spec_keys": ["min_workers"]},
        {"value": 2.0, "node_count": "4", "stage_name": "s", "has_num_workers": False,
         "spec_keys": ["max_workers"]},
        {"value": None, "node_count": "4", "stage_name": "s", "has_num_workers": True,
         "spec_keys": ["min_workers"]},
        {"value": None, "node_count": "4", "stage_name": "s", "has_num_workers": False, "spec_keys": []},
    ]
    for row in worker_sizing_rows:
        run_worker_sizing(row)

    pool_utils_ns = load_nodes(
        package / "backends" / "ray_actor_pool" / "utils.py",
        ["get_available_actor_pool_resources", "update_resource_baseline",
         "calculate_optimal_actors_for_resources", "_NoResourcesAvailableError"],
        extra={"math": math})
    pool_utils_ns["_LARGE_INT"] = 2 ** 31 - 1
    pool_utils_ns["get_stage_num_workers_per_node"] = globals()["get_stage_num_workers_per_node"]
    pool_utils_ns["get_num_workers_for_nodes"] = get_num_workers_for_nodes
    availability = [0.0, 0.0]

    def fake_available_resources(init_and_shutdown=False, ignore_head_node=False):
        return availability[0], availability[1]

    pool_utils_ns["get_available_cpu_gpu_resources"] = fake_available_resources
    pool_utils_ns["get_alive_ray_node_count"] = lambda ignore_head_node=False: alive_holder[0]

    class CaptureLogger:
        def info(self, *args):
            pass

        def warning(self, *args):
            warnings.append(args[0].format(*args[1:]))

    warnings = []
    pool_utils_ns["logger"] = CaptureLogger()
    alive_holder = [0]

    class PoolStage:
        def __init__(self, name, cpus, gpus, batch_size, num_workers, nwpn):
            self._name = name
            self.resources = SimpleNamespace(cpus=cpus, gpus=gpus)
            self._batch_size = batch_size
            self._num_workers = num_workers
            self._nwpn = nwpn

        @property
        def name(self):
            return self._name

        @property
        def batch_size(self):
            return self._batch_size

        def num_workers(self):
            return self._num_workers

        def num_workers_per_node(self):
            return self._nwpn

    def run_actor_pool(row):
        (record,) = run_cpp([dict(row, op="actor-pool")])
        availability[0] = row["avail_cpus"]
        availability[1] = row["avail_gpus"]
        expected_available = pool_utils_ns["get_available_actor_pool_resources"](
            row["reserved_cpus"], row["reserved_gpus"])
        assert record["available"] == f"{expected_available[0]!r},{expected_available[1]!r}", \
            (row, record, expected_available)
        expected_baseline = pool_utils_ns["update_resource_baseline"](
            (row["base0"], row["base1"]), reserved_cpus=row["reserved_cpus"],
            reserved_gpus=row["reserved_gpus"])
        assert record["baseline"] == f"{expected_baseline[0]!r},{expected_baseline[1]!r}", \
            (row, record, expected_baseline)
        stage = PoolStage(row["stage_name"], row["cpus"], row["gpus"],
                          int(row["batch_size"]) if row["has_batch"] else None,
                          row["num_workers"], row["nwpn"])
        alive_holder[0] = int(row["num_nodes"])
        del warnings[:]
        try:
            expected_actors = pool_utils_ns["calculate_optimal_actors_for_resources"](
                stage, int(row["num_tasks"]), (row["avail_cpus"], row["avail_gpus"]))
            no_resources = None
        except pool_utils_ns["_NoResourcesAvailableError"] as err:
            expected_actors, no_resources = None, str(err)
        got = record["actors"]
        if no_resources is not None:
            assert isinstance(got, str) and got.startswith("\x01NORES ") and \
                got[len("\x01NORES "):] == no_resources, (row, record, no_resources)
        else:
            assert decode_error(got) is None and int(got) == expected_actors, \
                (row, record, expected_actors)
        assert record["warning"] == (warnings[0] if warnings else ""), (row, record, warnings)

    actor_pool_rows = [
        {"stage_name": "s", "avail_cpus": 16.0, "avail_gpus": 0.0, "reserved_cpus": 0.0,
         "reserved_gpus": 0.0, "base0": 0.0, "base1": 0.0, "cur0": 0.0, "cur1": 0.0,
         "cpus": 1.0, "gpus": 0.0, "has_batch": True, "batch_size": "8", "num_tasks": "100",
         "num_workers": None, "nwpn": None, "num_nodes": "1"},
        {"stage_name": "s", "avail_cpus": 16.0, "avail_gpus": 0.0, "reserved_cpus": 0.0,
         "reserved_gpus": 0.0, "base0": 0.0, "base1": 0.0, "cur0": 0.0, "cur1": 0.0,
         "cpus": 1.0, "gpus": 0.0, "has_batch": False, "batch_size": "0", "num_tasks": "5",
         "num_workers": None, "nwpn": None, "num_nodes": "1"},
        {"stage_name": "s", "avail_cpus": 16.0, "avail_gpus": 0.0, "reserved_cpus": 0.0,
         "reserved_gpus": 0.0, "base0": 0.0, "base1": 0.0, "cur0": 0.0, "cur1": 0.0,
         "cpus": 1.0, "gpus": 0.0, "has_batch": True, "batch_size": "8", "num_tasks": "0",
         "num_workers": None, "nwpn": None, "num_nodes": "1"},
        {"stage_name": "s", "avail_cpus": 16.0, "avail_gpus": 2.0, "reserved_cpus": 0.0,
         "reserved_gpus": 0.0, "base0": 0.0, "base1": 0.0, "cur0": 0.0, "cur1": 0.0,
         "cpus": 4.0, "gpus": 0.5, "has_batch": True, "batch_size": "8", "num_tasks": "100",
         "num_workers": None, "nwpn": None, "num_nodes": "1"},
        {"stage_name": "s", "avail_cpus": 16.0, "avail_gpus": 0.0, "reserved_cpus": 0.0,
         "reserved_gpus": 0.0, "base0": 0.0, "base1": 0.0, "cur0": 0.0, "cur1": 0.0,
         "cpus": 1.0, "gpus": 0.0, "has_batch": True, "batch_size": "8", "num_tasks": "100",
         "num_workers": 20, "nwpn": None, "num_nodes": "1"},
        {"stage_name": "s", "avail_cpus": 16.0, "avail_gpus": 0.0, "reserved_cpus": 0.0,
         "reserved_gpus": 0.0, "base0": 0.0, "base1": 0.0, "cur0": 0.0, "cur1": 0.0,
         "cpus": 1.0, "gpus": 0.0, "has_batch": True, "batch_size": "8", "num_tasks": "100",
         "num_workers": 3, "nwpn": None, "num_nodes": "1"},
        {"stage_name": "s", "avail_cpus": 16.0, "avail_gpus": 0.0, "reserved_cpus": 0.0,
         "reserved_gpus": 0.0, "base0": 0.0, "base1": 0.0, "cur0": 0.0, "cur1": 0.0,
         "cpus": 1.0, "gpus": 0.0, "has_batch": True, "batch_size": "8", "num_tasks": "100",
         "num_workers": None, "nwpn": 2.0, "num_nodes": "4"},
        {"stage_name": "s", "avail_cpus": 16.0, "avail_gpus": 0.0, "reserved_cpus": 0.0,
         "reserved_gpus": 0.0, "base0": 0.0, "base1": 0.0, "cur0": 0.0, "cur1": 0.0,
         "cpus": 1.0, "gpus": 0.0, "has_batch": True, "batch_size": "8", "num_tasks": "100",
         "num_workers": None, "nwpn": 100.0, "num_nodes": "4"},
        {"stage_name": "s", "avail_cpus": 0.0, "avail_gpus": 0.0, "reserved_cpus": 0.0,
         "reserved_gpus": 0.0, "base0": 0.0, "base1": 0.0, "cur0": 0.0, "cur1": 0.0,
         "cpus": 1.0, "gpus": 0.0, "has_batch": True, "batch_size": "8", "num_tasks": "10",
         "num_workers": None, "nwpn": None, "num_nodes": "1"},
        {"stage_name": "s", "avail_cpus": 4.0, "avail_gpus": 0.0, "reserved_cpus": 1.5,
         "reserved_gpus": 0.0, "base0": 0.0, "base1": 0.0, "cur0": 0.0, "cur1": 0.0,
         "cpus": 1.0, "gpus": 0.0, "has_batch": True, "batch_size": "8", "num_tasks": "10",
         "num_workers": None, "nwpn": None, "num_nodes": "1"},
        {"stage_name": "s", "avail_cpus": 4.0, "avail_gpus": 0.0, "reserved_cpus": 0.0,
         "reserved_gpus": 0.0, "base0": 8.0, "base1": 0.0, "cur0": 4.0, "cur1": 0.0,
         "cpus": 1.0, "gpus": 0.0, "has_batch": True, "batch_size": "8", "num_tasks": "10",
         "num_workers": None, "nwpn": None, "num_nodes": "1"},
        {"stage_name": "s", "avail_cpus": 4.0, "avail_gpus": 0.0, "reserved_cpus": 0.0,
         "reserved_gpus": 0.0, "base0": 2.0, "base1": 0.0, "cur0": 4.0, "cur1": 0.0,
         "cpus": 1.0, "gpus": 0.0, "has_batch": True, "batch_size": "8", "num_tasks": "10",
         "num_workers": None, "nwpn": None, "num_nodes": "1"},
        {"stage_name": "s", "avail_cpus": 16.0, "avail_gpus": 0.0, "reserved_cpus": 0.0,
         "reserved_gpus": 0.0, "base0": 0.0, "base1": 0.0, "cur0": 0.0, "cur1": 0.0,
         "cpus": 1.0, "gpus": 0.0, "has_batch": True, "batch_size": "0", "num_tasks": "7",
         "num_workers": None, "nwpn": None, "num_nodes": "1"},
        {"stage_name": "s", "avail_cpus": 16.0, "avail_gpus": 0.0, "reserved_cpus": 0.0,
         "reserved_gpus": 0.0, "base0": 0.0, "base1": 0.0, "cur0": 0.0, "cur1": 0.0,
         "cpus": 1.0, "gpus": 0.0, "has_batch": True, "batch_size": "8", "num_tasks": "3",
         "num_workers": None, "nwpn": None, "num_nodes": "1"},
    ]
    for row in actor_pool_rows:
        run_actor_pool(row)

    globals()["deepcopy"] = deepcopy
    globals()["np"] = np
    globals()["RayStageSpecKeys"] = backend_utils_ns["RayStageSpecKeys"]
    load_definitions(package / "backends" / "ray_actor_pool" / "executor.py",
                     "_parse_runtime_env", "_get_actor_options")
    load_definitions(package / "backends" / "ray_actor_pool" / "executor.py",
                     "_get_stage_spec", "_generate_task_batches", owner="RayActorPoolExecutor")
    executor_parse_runtime_env = globals().pop("_parse_runtime_env")
    executor_get_actor_options = globals().pop("_get_actor_options")
    executor_get_stage_spec = globals().pop("_get_stage_spec")
    executor_generate_task_batches = globals().pop("_generate_task_batches")

    def run_task_batches(row):
        (record,) = run_cpp([dict(row, op="task-batches")])
        tasks = list(range(int(row["num_tasks"])))
        try:
            expected = executor_generate_task_batches(
                None, tasks, batch_size=None if row["batch_size"] is None else int(row["batch_size"]),
                num_output_tasks=None if row["num_output"] is None else int(row["num_output"]),
                task_weights=row["weights"])
            expected = [[int(task) for task in batch] for batch in expected]
            error = None
        except (ValueError, TypeError) as err:
            expected, error = None, str(err)
        got = record["batches"]
        if error is not None:
            assert decode_error(got) == error, (row, record, error)
        else:
            assert decode_error(got) is None and got == expected, (row, record, expected)

    task_batches_rows = [
        {"num_tasks": "5", "batch_size": "2", "num_output": None, "weights": None},
        {"num_tasks": "3", "batch_size": "10", "num_output": None, "weights": None},
        {"num_tasks": "3", "batch_size": "0", "num_output": None, "weights": None},
        {"num_tasks": "3", "batch_size": "-1", "num_output": None, "weights": None},
        {"num_tasks": "7", "batch_size": None, "num_output": "3", "weights": None},
        {"num_tasks": "3", "batch_size": None, "num_output": "10", "weights": None},
        {"num_tasks": "3", "batch_size": None, "num_output": "0", "weights": None},
        {"num_tasks": "3", "batch_size": None, "num_output": "-2", "weights": None},
        {"num_tasks": "3", "batch_size": None, "num_output": None, "weights": None},
        {"num_tasks": "3", "batch_size": "2", "num_output": "2", "weights": None},
        {"num_tasks": "3", "batch_size": None, "num_output": "2", "weights": [3, 1, 2]},
        {"num_tasks": "3", "batch_size": None, "num_output": "2", "weights": [2, 2, 1]},
        {"num_tasks": "3", "batch_size": None, "num_output": "2", "weights": [1, 2]},
        {"num_tasks": "3", "batch_size": None, "num_output": "0", "weights": [1, 2, 3]},
        {"num_tasks": "0", "batch_size": None, "num_output": "2", "weights": None},
        {"num_tasks": "1", "batch_size": None, "num_output": "3", "weights": [5]},
    ]
    for row in task_batches_rows:
        run_task_batches(row)

    class EnvStage:
        def __init__(self, name, cpus, gpus, nwpn, spec):
            self._name = name
            self.resources = SimpleNamespace(cpus=cpus, gpus=gpus)
            self._nwpn = nwpn
            self._spec = spec

        @property
        def name(self):
            return self._name

        def num_workers_per_node(self):
            return self._nwpn

        def ray_stage_spec(self):
            return self._spec

    def run_runtime_env(row):
        (record,) = run_cpp([dict(row, op="runtime-env")])
        captured = []
        original_warning = logger.warning
        logger.warning = lambda *args: captured.append(args[0] % args[1:])
        try:
            expected_env = executor_parse_runtime_env(row["runtime_env"])
        finally:
            logger.warning = original_warning
        assert decode_error(record["env"]) is None and record["env"] == expected_env, \
            (row, record, expected_env)
        assert record["env_warning"] == (captured[0] if captured else ""), (row, record, captured)
        stage = EnvStage(row["stage_name"], row["cpus"], row["gpus"],
                         2.0 if row["has_nwpn"] else None, row["spec"])
        expected_options = executor_get_actor_options(stage)
        assert decode_error(record["options"]) is None and record["options"] == expected_options, \
            (row, record, expected_options)
        try:
            executor_get_stage_spec(stage)
            expected_error = None
        except RuntimeError as err:
            expected_error = str(err)
        assert (record["spec_error"] == "") == (expected_error is None), (row, record)
        if expected_error is not None:
            assert record["spec_error"] == expected_error, (row, record, expected_error)

    runtime_env_rows = [
        {"runtime_env": {}, "has_nwpn": False, "cpus": 1.0, "gpus": 0.0, "spec": {},
         "stage_name": "s"},
        {"runtime_env": {"env_vars": {"A": "1"}}, "has_nwpn": False, "cpus": 2.5, "gpus": 0.0,
         "spec": {}, "stage_name": "s"},
        {"runtime_env": {"env_vars": {"RAY_EXPERIMENTAL_NOSET_CUDA_VISIBLE_DEVICES": "1",
                                      "B": "2"}},
         "has_nwpn": False, "cpus": 1.0, "gpus": 0.0, "spec": {}, "stage_name": "s"},
        {"runtime_env": {"pip": ["x"], "working_dir": "w"}, "has_nwpn": False, "cpus": 1.0,
         "gpus": 0.0, "spec": {}, "stage_name": "s"},
        {"runtime_env": {}, "has_nwpn": True, "cpus": 1.0, "gpus": 0.5, "spec": {},
         "stage_name": "s"},
        {"runtime_env": {}, "has_nwpn": False, "cpus": 1.0, "gpus": 0.0,
         "spec": {"use_task_weights": True}, "stage_name": "s"},
        {"runtime_env": {}, "has_nwpn": False, "cpus": 1.0, "gpus": 0.0,
         "spec": {"use_task_weights": True, "is_raft_actor": True}, "stage_name": "s"},
        {"runtime_env": {}, "has_nwpn": False, "cpus": 1.0, "gpus": 0.0,
         "spec": {"use_task_weights": False}, "stage_name": "s"},
        {"runtime_env": {}, "has_nwpn": False, "cpus": 1.0, "gpus": 0.0,
         "spec": {"is_raft_actor": True}, "stage_name": "s"},
    ]
    for row in runtime_env_rows:
        run_runtime_env(row)

    class FakeActorPoolStrategy:
        """Mimics ray 2.57.0 ActorPoolStrategy construction (ray[data]>=2.57.0)."""

        def __init__(self, *, size=None, min_size=None, max_size=None, initial_size=None,
                     max_tasks_in_flight_per_actor=None, enable_true_multi_threading=False):
            if size is not None:
                if size < 1:
                    raise ValueError("size must be >= 1", size)
                if max_size is not None or min_size is not None or initial_size is not None:
                    raise ValueError(
                        "min_size, max_size, and initial_size cannot be set at the same time as "
                        "`size`")
                min_size = max_size = initial_size = size
            if min_size is not None and min_size < 1:
                raise ValueError("min_size must be >= 1", min_size)
            if max_size is not None:
                if min_size is None:
                    min_size = 1
                if min_size > max_size:
                    raise ValueError("min_size must be <= max_size", min_size, max_size)
            self.min_size = min_size or 1
            self.max_size = max_size or float("inf")
            if initial_size is not None:
                if initial_size < self.min_size:
                    raise ValueError(
                        f"initial_size ({initial_size}) must be >= min_size ({self.min_size})")
                if self.max_size != float("inf") and initial_size > self.max_size:
                    raise ValueError(
                        f"initial_size ({initial_size}) must be <= max_size ({self.max_size})")
            self.initial_size = initial_size or self.min_size

    class PDBase:
        def setup(self):
            pass

    data_utils_ns = load_nodes(
        package / "backends" / "ray_data" / "utils.py",
        ["get_actor_compute_strategy_for_stage", "is_actor_stage"],
        extra={"ActorPoolStrategy": FakeActorPoolStrategy,
               "RayStageSpecKeys": backend_utils_ns["RayStageSpecKeys"],
               "ProcessingStage": PDBase})

    class DataStage:
        def __init__(self, name, num_workers, spec):
            self._name = name
            self._num_workers = num_workers
            self._spec = spec

        @property
        def name(self):
            return self._name

        def num_workers(self):
            return self._num_workers

        def ray_stage_spec(self):
            return self._spec

    def run_ray_data(row):
        (record,) = run_cpp([dict(row, op="ray-data")])
        spec = {key: value for key, value in (("min_workers", row["min_workers"]),
                                              ("max_workers", row["max_workers"]),
                                              ("initial_workers", row["initial_workers"]))
                if value is not None}
        stage = DataStage(row["stage_name"], row["num_workers"], spec)
        try:
            strategy = data_utils_ns["get_actor_compute_strategy_for_stage"](stage)
            expected = {"fixed": row["num_workers"] is not None and row["num_workers"] > 0,
                        "min": strategy.min_size,
                        "max": "inf" if strategy.max_size == float("inf")
                        else str(int(strategy.max_size)),
                        "initial": strategy.initial_size}
            error = None
        except ValueError as err:
            expected, error = None, str(err)
        got = record["strategy"]
        if error is not None:
            assert decode_error(got) == error, (row, record, error)
        else:
            assert decode_error(got) is None and got == expected, (row, record, expected)
        if row["setup_overridden"]:
            actor_cls = type("S", (PDBase,), {"setup": lambda self: None})
        else:
            actor_cls = type("S", (PDBase,), {})
        actor_stage = actor_cls()
        actor_stage.resources = SimpleNamespace(cpus=row["cpus"], gpus=row["gpus"])
        assert record["is_actor"] == data_utils_ns["is_actor_stage"](actor_stage), (row, record)

    ray_data_rows = [
        {"stage_name": "s", "num_workers": 4, "min_workers": None, "max_workers": None,
         "initial_workers": None, "setup_overridden": False, "cpus": 1.0, "gpus": 0.0},
        {"stage_name": "s", "num_workers": None, "min_workers": None, "max_workers": None,
         "initial_workers": None, "setup_overridden": False, "cpus": 1.0, "gpus": 0.0},
        {"stage_name": "s", "num_workers": None, "min_workers": 2, "max_workers": None,
         "initial_workers": None, "setup_overridden": True, "cpus": 1.0, "gpus": 0.0},
        {"stage_name": "s", "num_workers": None, "min_workers": 2, "max_workers": 5,
         "initial_workers": None, "setup_overridden": False, "cpus": 0.0, "gpus": 1.0},
        {"stage_name": "s", "num_workers": None, "min_workers": 2, "max_workers": 5,
         "initial_workers": 4, "setup_overridden": False, "cpus": 2.0, "gpus": 1.0},
        {"stage_name": "s", "num_workers": None, "min_workers": 0, "max_workers": None,
         "initial_workers": None, "setup_overridden": False, "cpus": 1.0, "gpus": 0.0},
        {"stage_name": "s", "num_workers": None, "min_workers": 3, "max_workers": 2,
         "initial_workers": None, "setup_overridden": False, "cpus": 1.0, "gpus": 0.0},
        {"stage_name": "s", "num_workers": None, "min_workers": 2, "max_workers": None,
         "initial_workers": 1, "setup_overridden": False, "cpus": 1.0, "gpus": 0.0},
        {"stage_name": "s", "num_workers": None, "min_workers": None, "max_workers": 4,
         "initial_workers": 5, "setup_overridden": False, "cpus": 1.0, "gpus": 0.0},
        {"stage_name": "s", "num_workers": None, "min_workers": None, "max_workers": None,
         "initial_workers": 5, "setup_overridden": False, "cpus": 1.0, "gpus": 0.0},
        {"stage_name": "s", "num_workers": 0, "min_workers": None, "max_workers": None,
         "initial_workers": None, "setup_overridden": False, "cpus": 1.0, "gpus": 0.0},
    ]
    for row in ray_data_rows:
        run_ray_data(row)

    diag_ns = load_nodes(
        package / "backends" / "ray_data" / "diagnostics.py",
        ["format_logfmt_event", "execution_resource_fields", "DiagnosticsInstallStatus"],
        extra={"json": json, "StrEnum": StrEnum, "Any": Any})

    def run_diagnostics(row):
        (record,) = run_cpp([dict(row, op="diagnostics")])
        fields = {}
        for key, kind, value in row["fields"]:
            if kind == "str":
                fields[key] = value
            elif kind == "null":
                fields[key] = None
            elif kind == "bool":
                fields[key] = value == "true"
            elif kind == "int":
                fields[key] = int(value)
            elif kind == "float":
                fields[key] = float(value)
            else:
                fields[key] = value
        assert record["line"] == diag_ns["format_logfmt_event"](row["event"], fields), \
            (row, record)
        if row["res"] is None:
            expected_fields = diag_ns["execution_resource_fields"](row["prefix"], None)
        else:
            expected_fields = diag_ns["execution_resource_fields"](
                row["prefix"], SimpleNamespace(cpu=row["res"][0], gpu=row["res"][1],
                                               memory=row["res"][2],
                                               object_store_memory=row["res"][3]))

        def render(value):
            if isinstance(value, str):
                return json.dumps(value)
            if value is None:
                return "null"
            if isinstance(value, bool):
                return str(value).lower()
            return str(value)

        expected_tokens = [f"{key}={render(value)}" for key, value in expected_fields.items()]
        assert record["res_fields"] == expected_tokens, (row, record, expected_tokens)

    diagnostics_rows = [
        {"event": "ev",
         "fields": [["s1", "str", "a b"], ["n", "null", ""], ["b", "bool", "true"],
                    ["i", "int", "42"], ["f", "float", "0.5"], ["r", "str", "x y"]],
         "prefix": "p", "res": None},
        {"event": "e2", "fields": [["q", "str", 'a"b']], "prefix": "used",
         "res": [1.5, 0.0, 1024.0, None]},
        # json.dumps(ensure_ascii=True) quoting: '/' stays bare, non-ASCII becomes \uXXXX
        # escapes, and spaces/quotes force the value into quotes.
        {"event": "e/v 中", "fields": [["path", "str", "a/b/c"], ["msg", "str", "héllo/中😀"],
                                      ["esc", "str", 'q"=\n'], ["plain", "str", "x"],
                                      ["ctl", "str", "a\x7f\x0b b"]],
         "prefix": "p2", "res": None},
    ]
    for row in diagnostics_rows:
        run_diagnostics(row)

    globals()["Comms"] = SimpleNamespace(valid_nccl_placements="ray-actor")
    load_definitions(package / "backends" / "internal" / "raft" / "ray_comms.py", "__init__",
                     owner="Comms")
    comms_init = globals().pop("__init__")

    def run_raft_comms(row):
        (record,) = run_cpp([dict(row, op="raft-comms")])
        target = SimpleNamespace()
        try:
            comms_init(target, nccl_root_location=row["location"])
            expected_error = None
        except ValueError as err:
            expected_error = str(err)
        got = record["resolved"]
        if expected_error is not None:
            assert decode_error(got) == expected_error, (row, record, expected_error)
        else:
            assert decode_error(got) is None and got == row["location"].lower(), (row, record)
        assert target.nccl_root_location == row["location"].lower(), (row,)

    for row in ({"location": "ray-actor"}, {"location": "RAY-ACTOR"}, {"location": "client"},
                {"location": ""}, {"location": "ray"}):
        run_raft_comms(row)

    def load_class_with_bases(path, class_name, method_names, bases, extra):
        tree = ast.parse(Path(path).read_text())
        cls = next(node for node in tree.body
                   if isinstance(node, ast.ClassDef) and node.name == class_name)
        body = [node for node in cls.body if getattr(node, "name", None) in method_names]
        rewritten = ast.ClassDef(name=class_name,
                                 bases=[ast.Name(id=base, ctx=ast.Load()) for base in bases],
                                 keywords=[], body=body, decorator_list=[])
        module = ast.Module(body=[rewritten], type_ignores=[])
        ast.fix_missing_locations(module)
        namespace = dict(extra)
        exec(compile(module, str(path), "exec"), namespace)
        return namespace[class_name]

    vendored_backends = Path(__file__).resolve().parent.parent / "upstream" / "nemo_curator" / "backends"

    def xenna_file(name):
        # The xenna backend source is vendored under curator-cpp/upstream; prefer it and make
        # sure it has not drifted from the upstream checkout when both are present.
        vendored_path = vendored_backends / "xenna" / name
        upstream_path = package / "backends" / "xenna" / name
        if vendored_path.is_file():
            if upstream_path.is_file():
                assert vendored_path.read_bytes() == upstream_path.read_bytes(), \
                    (vendored_path, upstream_path)
            return vendored_path
        return upstream_path

    recorded_stage_specs = []

    class FakeStageSpec:
        def __init__(self, **kwargs):
            self.kwargs = kwargs
            recorded_stage_specs.append(kwargs)

    class FakeMode:
        def __init__(self, name):
            self.name = name

    class FakeExecutionMode:
        STREAMING = FakeMode("STREAMING")
        BATCH = FakeMode("BATCH")

    class FakeVerbosityLevel:
        INFO = 2

    class EmptyTaskStub:
        pass

    fake_ray = SimpleNamespace(init=lambda **kwargs: None, shutdown=lambda: None)
    fake_pipelines = SimpleNamespace(
        StageSpec=FakeStageSpec, ExecutionMode=FakeExecutionMode,
        StreamingSpecificSpec=lambda **kwargs: ("streaming", kwargs),
        PipelineConfig=lambda **kwargs: ("config", kwargs),
        PipelineSpec=lambda **kwargs: ("spec", kwargs),
        run_pipeline=lambda spec: [], Stage=object, RuntimeEnv=object)

    base_ns = load_nodes(package / "backends" / "base.py",
                         ["BaseExecutor", "BaseStageAdapter", "NodeInfo", "WorkerMetadata"],
                         extra={"ignore_ray_head_node": lambda: False, "Any": Any,
                                "Task": type("Task", (), {})})
    BaseExecutor = base_ns["BaseExecutor"]
    BaseStageAdapter = base_ns["BaseStageAdapter"]

    XennaExecutor = load_class_with_bases(
        xenna_file("executor.py"), "XennaExecutor",
        {"__init__", "_get_pipeline_config", "execute"}, ["BaseExecutor"],
        extra={"Any": Any, "ray": fake_ray, "logger": logger, "VerbosityLevel": FakeVerbosityLevel,
               "pipelines_v1": fake_pipelines, "BaseExecutor": BaseExecutor,
               "get_stage_num_workers_per_node": globals()["get_stage_num_workers_per_node"],
               "register_loguru_serializer": lambda: None,
               "validate_num_workers_per_node": validate_num_workers_per_node,
               "create_named_xenna_stage_adapter": lambda stage: ("adapter", stage.name),
               "EmptyTask": EmptyTaskStub,
               "Task": type("Task", (), {}), "ProcessingStage": object})

    class XennaStageStub:
        def __init__(self, name, spec, num_workers, nwpn):
            self._name = name
            self._spec = spec
            self._num_workers = num_workers
            self._nwpn = nwpn

        @property
        def name(self):
            return self._name

        def xenna_stage_spec(self):
            return self._spec

        def num_workers(self):
            return self._num_workers

        def num_workers_per_node(self):
            return self._nwpn

    def run_xenna_executor(row):
        (record,) = run_cpp([dict(row, op="xenna-executor")])
        try:
            executor = XennaExecutor(config=row["config"] or {},
                                     ignore_head_node=row["ignore_head_node"])
            init_error = None
        except ValueError as err:
            executor, init_error = None, str(err)
        assert (record["init_error"] == "") == (init_error is None), (row, record)
        if init_error is not None:
            assert record["init_error"] == init_error, (row, record)
            return
        expected_value = executor._get_pipeline_config(row["key"])
        assert record["config_value"] == expected_value, (row, record, expected_value)
        stage = XennaStageStub(row["stage_name"], row["spec"],
                               row["num_workers"] if row["has_num_workers"] else None,
                               row["method_nwpn"])
        recorded_stage_specs.clear()
        try:
            executor.execute([stage])
            spec_error = None
        except (ValueError, TypeError) as err:
            spec_error = str(err)
        assert (record["spec_error"] == "") == (spec_error is None), (row, record)
        got = record["sizing"]
        if spec_error is not None:
            assert decode_error(got) == spec_error, (row, record, spec_error)
        else:
            assert decode_error(got) is None, (row, record)
            expected_kwargs = recorded_stage_specs[0]
            expected = {"num_workers": expected_kwargs["num_workers"],
                        "num_workers_per_node": expected_kwargs["num_workers_per_node"]}
            assert got == expected, (row, record, expected)

    xenna_executor_rows = [
        {"ignore_head_node": True, "config": None, "key": "logging_interval", "spec": {},
         "has_num_workers": False, "num_workers": None, "method_nwpn": None, "stage_name": "s"},
        {"ignore_head_node": False, "config": None, "key": "logging_interval", "spec": {},
         "has_num_workers": False, "num_workers": None, "method_nwpn": None, "stage_name": "s"},
        {"ignore_head_node": False, "config": None, "key": "ignore_failures", "spec": {},
         "has_num_workers": False, "num_workers": None, "method_nwpn": None, "stage_name": "s"},
        {"ignore_head_node": False, "config": None, "key": "execution_mode", "spec": {},
         "has_num_workers": False, "num_workers": None, "method_nwpn": None, "stage_name": "s"},
        {"ignore_head_node": False, "config": None, "key": "cpu_allocation_percentage", "spec": {},
         "has_num_workers": False, "num_workers": None, "method_nwpn": None, "stage_name": "s"},
        {"ignore_head_node": False, "config": None, "key": "autoscale_interval_s", "spec": {},
         "has_num_workers": False, "num_workers": None, "method_nwpn": None, "stage_name": "s"},
        {"ignore_head_node": False, "config": None, "key": "missing_key", "spec": {},
         "has_num_workers": False, "num_workers": None, "method_nwpn": None, "stage_name": "s"},
        {"ignore_head_node": False, "config": {"logging_interval": 30, "execution_mode": "batch"},
         "key": "logging_interval", "spec": {},
         "has_num_workers": False, "num_workers": None, "method_nwpn": None, "stage_name": "s"},
        {"ignore_head_node": False, "config": {"logging_interval": 30, "execution_mode": "batch"},
         "key": "ignore_failures", "spec": {},
         "has_num_workers": False, "num_workers": None, "method_nwpn": None, "stage_name": "s"},
        {"ignore_head_node": False, "config": None, "key": "logging_interval",
         "spec": {"num_workers": 3},
         "has_num_workers": False, "num_workers": None, "method_nwpn": None, "stage_name": "s"},
        {"ignore_head_node": False, "config": None, "key": "logging_interval", "spec": {},
         "has_num_workers": False, "num_workers": None, "method_nwpn": 2.0, "stage_name": "s"},
        {"ignore_head_node": False, "config": None, "key": "logging_interval",
         "spec": {"num_workers_per_node": 1},
         "has_num_workers": False, "num_workers": None, "method_nwpn": 2.0, "stage_name": "s"},
        {"ignore_head_node": False, "config": None, "key": "logging_interval", "spec": {},
         "has_num_workers": True, "num_workers": 4, "method_nwpn": 2.0, "stage_name": "s"},
        {"ignore_head_node": False, "config": None, "key": "logging_interval",
         "spec": {"num_workers_per_node": 2},
         "has_num_workers": True, "num_workers": 4, "method_nwpn": None, "stage_name": "s"},
        {"ignore_head_node": False, "config": None, "key": "logging_interval",
         "spec": {"num_workers_per_node": 2},
         "has_num_workers": False, "num_workers": None, "method_nwpn": None, "stage_name": "s"},
        {"ignore_head_node": False, "config": None, "key": "logging_interval",
         "spec": {"num_workers_per_node": 0},
         "has_num_workers": False, "num_workers": None, "method_nwpn": None, "stage_name": "s"},
        {"ignore_head_node": False, "config": None, "key": "logging_interval", "spec": {},
         "has_num_workers": False, "num_workers": None, "method_nwpn": -1.0, "stage_name": "s"},
        {"ignore_head_node": False, "config": None, "key": "logging_interval",
         "spec": {"num_workers_per_node": 0},
         "has_num_workers": False, "num_workers": None, "method_nwpn": -1.0, "stage_name": "s"},
        # A null spec entry is treated as unset, like upstream validate_num_workers_per_node(None).
        {"ignore_head_node": False, "config": None, "key": "logging_interval",
         "spec": {"num_workers_per_node": None},
         "has_num_workers": False, "num_workers": None, "method_nwpn": None, "stage_name": "s"},
        # A non-numeric spec entry raises the upstream TypeError.
        {"ignore_head_node": False, "config": None, "key": "logging_interval",
         "spec": {"num_workers_per_node": "2"},
         "has_num_workers": False, "num_workers": None, "method_nwpn": None, "stage_name": "s"},
    ]
    for row in xenna_executor_rows:
        run_xenna_executor(row)

    class FakeXennaResources:
        def __init__(self, cpus=None, gpus=None):
            self.cpus = cpus
            self.gpus = gpus

    adapter_tree = ast.parse(xenna_file("adapter.py").read_text())
    adapter_nodes = []
    for node in adapter_tree.body:
        if isinstance(node, ast.ClassDef) and node.name == "CuratorRuntimeEnv":
            adapter_nodes.append(ast.ClassDef(name="CuratorRuntimeEnv", bases=[], keywords=[],
                                              body=node.body, decorator_list=[]))
        elif isinstance(node, ast.ClassDef) and node.name == "XennaStageAdapter":
            adapter_nodes.append(ast.ClassDef(
                name="XennaStageAdapter",
                bases=[ast.Name(id="BaseStageAdapter", ctx=ast.Load()),
                       ast.Name(id="FakeXennaStage", ctx=ast.Load())],
                keywords=[], body=node.body, decorator_list=[]))
        elif isinstance(node, ast.FunctionDef) and node.name == "create_named_xenna_stage_adapter":
            adapter_nodes.append(node)
    adapter_module = ast.Module(body=adapter_nodes, type_ignores=[])
    ast.fix_missing_locations(adapter_module)
    adapter_ns = {
        "Any": Any,
        "ray": SimpleNamespace(runtime_env=SimpleNamespace(RuntimeEnv=object)),
        "logger": logger,
        "BaseStageAdapter": BaseStageAdapter,
        "NodeInfo": base_ns["NodeInfo"],
        "WorkerMetadata": base_ns["WorkerMetadata"],
        "FakeXennaStage": object,
        "pipelines_v1": fake_pipelines,
        "XennaNodeInfo": object,
        "XennaWorkerMetadata": object,
        "XennaResources": FakeXennaResources,
        "Task": type("Task", (), {}),
        "ProcessingStage": object,
    }
    exec(compile(adapter_module, str(xenna_file("adapter.py")), "exec"),
         adapter_ns)
    CuratorRuntimeEnv = adapter_ns["CuratorRuntimeEnv"]
    XennaStageAdapter = adapter_ns["XennaStageAdapter"]
    create_named_xenna_stage_adapter = adapter_ns["create_named_xenna_stage_adapter"]

    class AdapterStage:
        def __init__(self, runtime_env, batch_size):
            self.runtime_env = runtime_env
            self.batch_size = batch_size
            self.resources = SimpleNamespace(cpus=2.0, gpus=0.5)

    def run_xenna_adapter(row):
        (record,) = run_cpp([dict(row, op="xenna-adapter")])
        runtime_env = {}
        for key, fragment in row["runtime_env"]:
            runtime_env[key] = json.loads(fragment)
        expected_env = CuratorRuntimeEnv(runtime_env)
        assert decode_error(record["extra"]) is None and record["extra"] == \
            expected_env.extra_env_vars, (row, record, expected_env.extra_env_vars)
        assert record["format"] == expected_env.format(), (row, record,
                                                           expected_env.format())
        stage_runtime_env = None if row["env_null"] else runtime_env
        adapter = XennaStageAdapter(AdapterStage(
            stage_runtime_env, int(row["batch_size"]) if row["has_batch"] else None))
        assert int(record["batch"]) == adapter.stage_batch_size, (row, record)
        env_info = adapter.env_info
        assert record["env_present"] == (env_info is not None), (row, record)
        if env_info is not None:
            assert isinstance(env_info, CuratorRuntimeEnv), (row,)
            assert env_info.extra_env_vars == expected_env.extra_env_vars, (row,)
        stage_cls = type(row["stage_class_name"], (), {
            "runtime_env": None,
            "batch_size": 1,
            "resources": SimpleNamespace(cpus=1.0, gpus=0.0),
        })
        named = create_named_xenna_stage_adapter(stage_cls())
        assert record["adapter_name"] == type(named).__name__, (row, record,
                                                                type(named).__name__)

    xenna_adapter_rows = [
        {"runtime_env": [], "has_batch": False, "batch_size": "0",
         "stage_class_name": "MyStage", "env_null": True},
        {"runtime_env": [["env_vars", '{"A": "1", "B": "2"}'], ["pip", '["x"]']],
         "has_batch": True, "batch_size": "8", "stage_class_name": "MyStage",
         "env_null": False},
        {"runtime_env": [["working_dir", '"w"']], "has_batch": False, "batch_size": "0",
         "stage_class_name": "Other", "env_null": False},
        {"runtime_env": [["env_vars", "{}"]], "has_batch": False, "batch_size": "0",
         "stage_class_name": "Other", "env_null": False},
    ]
    for row in xenna_adapter_rows:
        run_xenna_adapter(row)


def compare_per_extension():
    meta = root.parents[1] / "utils" / "code_meta.csv"
    documents = [
        "int main() {\n  return 0;\n}\n",
        "short",
        "a" * 1200,
        "b" * 600,
        "c" * 1000,
        "c" * 1001,
        "d" * 500,
        "d" * 501,
        "x\n" * 200,
        "\u4e2d\u6587\u4e2d\u6587\n\u4e2d\u6587",
        "\n".join(["y" * 150] * 3),
        "a\n" + "b" * 500,
        "\u03b1\u03b2\u03b3" * 100,
        " ".join(["z"] * 10) + "\n" * 30,
        "\t \t \n" * 40,
        "\U0001f642" * 50,
        "A1?!\n" * 20,
        "!@#$%^&*()_+" * 100,
        "0123456789" * 100,
    ]
    rows = [{"text": text, "id": i} for i, text in enumerate(documents)]

    def run(lang, extension, metadata, data_rows):
        args = [sys.argv[1], "score-filter", "--filter", "per-extension", "--lang", lang,
                "--metadata-file", str(metadata), "--score-field", "score"]
        args += ["--no-extension"] if extension is None else ["--extension", extension]
        result = subprocess.run(args, input=encode(data_rows).encode("utf-8"), capture_output=True)
        # Decode without universal-newline translation: upstream prints raw control characters.
        return result.returncode, result.stdout.decode("utf-8"), result.stderr.decode("utf-8")

    for lang in ["c++", "c-sharp", "f-sharp", "C#", "F#", "python", "Python", "ada", "javascript", "",
                 "missing-lang"]:
        for extension in ["cpp", "h", "cs", "fs", "py", "js", "adb", "", None, "missing-ext"]:
            printed = io.StringIO()
            try:
                with contextlib.redirect_stdout(printed):
                    filter_obj = PerExtensionFilter(lang, extension, metadata_file=str(meta))
                    expected = [filter_obj.score_document(row["text"]) for row in rows]
            except ValueError as error:
                expected, failure = None, f"ValueError: {error}"
            else:
                failure = None
            status, output, error_output = run(lang, extension, meta, rows)
            if expected is None:
                assert status == 2 and output == "" and failure in error_output, (lang, extension, status, error_output)
                continue
            assert status == 0, (lang, extension, status, error_output)
            got = [(record["id"], record["score"]) for record in records(output)]
            wanted = [(row["id"], score) for row, score in zip(rows, expected) if score != 0]
            assert got == wanted, (lang, extension, got, wanted)
            assert error_output == printed.getvalue(), (lang, extension, error_output, printed.getvalue())

    # Upstream divides by len(source) and raises ZeroDivisionError for an empty document.
    try:
        with contextlib.redirect_stdout(io.StringIO()):
            PerExtensionFilter("c++", "cpp", metadata_file=str(meta)).score_document("")
    except ZeroDivisionError:
        pass
    else:
        raise AssertionError("Upstream did not raise ZeroDivisionError for an empty document")
    status, output, error_output = run("c++", "cpp", meta, [{"text": ""}])
    assert status == 1 and output == "" and "ZeroDivisionError" in error_output, (status, error_output)

    status, output, error_output = run("c++", "cpp", root / "missing-code-meta.csv", rows)
    assert status == 2 and output == "" and "FileNotFoundError" in error_output, (status, error_output)

    for extra in (["--min", "1"], ["--max", "1"], ["--ngram-size", "2"], ["--prefix-length", "5"], ["--count-all"]):
        result = cli("--filter", "per-extension", "--lang", "c++", "--extension", "cpp",
                     "--metadata-file", str(meta), *extra, input_data=encode(rows))
        assert result.returncode == 2 and not result.stdout, extra
    for options in (["--filter", "word-count", "--extension", "cpp"],
                    ["--filter", "word-count", "--no-extension"],
                    ["--filter", "word-count", "--metadata-file", str(meta)],
                    ["--filter", "per-extension", "--lang", "c++"],
                    ["--filter", "per-extension", "--lang", "c++", "--extension", "cpp", "--no-extension"]):
        result = cli(*options, input_data=encode(rows))
        assert result.returncode == 2 and not result.stdout, options


def compare_cosmos_xenna():
    """Differential parity for the pure logic ported from cosmos-xenna v0.2.0
    (utils/approx.py, pipelines/private/specs.py, pipelines/private/resources.py).

    cosmos_xenna is plain Python, so the upstream functions/classes are executed directly from
    the vendored sources. attrs is not installed here; an attrs shim on top of dataclasses
    reproduces the upstream behavior for the classes exercised below (field order, defaults,
    deepcopy, attrs.fields() iteration, attrs repr format)."""
    import abc
    import copy
    import dataclasses as dc
    import enum
    import multiprocessing
    import typing

    vendored_cosmos = Path(__file__).resolve().parent.parent / "upstream" / "cosmos_xenna"
    upstream_checkout = Path("/tmp/cosmos-xenna/cosmos_xenna")
    # cosmos-xenna v0.2.0 (tag 9c92a674a5e8b3e09a033d64b74fcc10e528ec40, the version pinned by
    # Curator's pyproject) sha256 manifest: without a checkout the vendored bytes are checked
    # against this manifest instead.
    cosmos_sha256 = {
        "utils/approx.py": "23cecfacb925d1ce1f50881836d067fc6d923c8d806f8869ff81453b614b0936",
        "utils/verbosity.py": "276e6496682b3ae7cd836d6d7baab9803c7bb7d600df6b6d75e13a72481ad670",
        "pipelines/private/specs.py": "60e8b1c0d5fe0da185111eab2ac748d1ab113ed578cd32d9ca2d481039197498",
        "pipelines/private/resources.py": "816ae4e6e5d174e753cffc3cba01078e2dab939d745a965c000273e29c577c3c",
    }

    def cosmos_file(name):
        vendored_path = vendored_cosmos / name
        content = vendored_path.read_bytes()
        if upstream_checkout.is_dir():
            upstream_path = upstream_checkout / name
            if upstream_path.is_file():
                assert content == upstream_path.read_bytes(), (vendored_path, upstream_path)
        elif name in cosmos_sha256:
            assert hashlib.sha256(content).hexdigest() == cosmos_sha256[name], \
                (vendored_path, "drifted from cosmos-xenna v0.2.0 manifest")
        return vendored_path

    def run_cpp(rows):
        result = subprocess.run([sys.argv[2], "pipeline"], input=encode(rows),
                                capture_output=True, text=True, encoding="utf-8")
        assert result.returncode == 0, result.stderr
        return records(result.stdout)

    def decode_error(value):
        if isinstance(value, str) and value.startswith("\x01ERR "):
            return value[len("\x01ERR "):]
        return None

    class _FieldFactory:
        def __init__(self, factory):
            self.factory = factory

    class _AttrsShim:
        @staticmethod
        def define(cls=None, **kwargs):
            def wrap(c):
                for name, value in list(vars(c).items()):
                    if isinstance(value, _FieldFactory):
                        setattr(c, name, dc.field(default_factory=value.factory))
                return dc.dataclass(c)

            return wrap(cls) if cls is not None else wrap

        @staticmethod
        def field(**kwargs):
            return _FieldFactory(kwargs["factory"])

        @staticmethod
        def fields(cls):
            return dc.fields(cls)

    future_annotations = ast.ImportFrom(module="__future__",
                                          names=[ast.alias(name="annotations")], level=0)

    def load_cosmos_nodes(path, names, extra=None):
        tree = ast.parse(Path(path).read_text())
        nodes = [node for node in tree.body
                 if (isinstance(node, (ast.FunctionDef, ast.ClassDef)) and node.name in names)
                 or (isinstance(node, ast.Assign)
                     and any(isinstance(target, ast.Name) and target.id in names
                             for target in node.targets))]
        module = ast.Module(body=[future_annotations, *nodes], type_ignores=[])
        ast.fix_missing_locations(module)
        namespace = {"attrs": _AttrsShim, "uuid": uuid, "os": os, "typing": typing}
        if extra:
            namespace.update(extra)
        exec(compile(module, str(path), "exec"), namespace)
        return namespace

    # utils/approx.py is dependency-free: exec the vendored file whole.
    approx_ns = {}
    exec(compile(ast.parse(cosmos_file("utils/approx.py").read_text()),
                 str(cosmos_file("utils/approx.py")), "exec"), approx_ns)

    # utils/verbosity.py defines the VerbosityLevel IntEnum used by the spec defaults.
    verbosity_ns = {}
    exec(compile(ast.parse(cosmos_file("utils/verbosity.py").read_text()),
                 str(cosmos_file("utils/verbosity.py")), "exec"), verbosity_ns)
    VerbosityLevel = verbosity_ns["VerbosityLevel"]

    class ParamsRecorder:
        def __init__(self, **kwargs):
            for key, value in kwargs.items():
                setattr(self, key, value)

    class FakeRuntimeEnv:
        pass

    stage_shim = SimpleNamespace(Interface=object, Params=ParamsRecorder)
    runtime_envs_shim = SimpleNamespace(RuntimeEnv=FakeRuntimeEnv)

    resources_ns = load_cosmos_nodes(
        cosmos_file("pipelines/private/resources.py"),
        ["PoolOfResources", "GpuResources", "GpuAllocationInternal", "GpuAllocation",
         "WorkerResources", "NcclRendevousParams", "DistributedExecutionParams", "WorkerMetadata",
         "NodeInfo", "Resources", "NodeResources", "ClusterResources", "GpuInfo",
         "ResourceInfoFromNode", "ResourceInfoFromRay", "parse_visible_cuda_devices",
         "filter_gpus_by_cuda_visible_devices", "_get_gpus", "_get_cpu_count"],
        extra={"logger": logger})
    PoolOfResources = resources_ns["PoolOfResources"]
    Resources = resources_ns["Resources"]
    GpuResources = resources_ns["GpuResources"]
    NodeResources = resources_ns["NodeResources"]
    ClusterResources = resources_ns["ClusterResources"]
    GpuInfo = resources_ns["GpuInfo"]
    ResourceInfoFromRay = resources_ns["ResourceInfoFromRay"]
    ResourceInfoFromNode = resources_ns["ResourceInfoFromNode"]
    DistributedExecutionParams = resources_ns["DistributedExecutionParams"]
    NcclRendevousParams = resources_ns["NcclRendevousParams"]
    WorkerResources = resources_ns["WorkerResources"]
    WorkerMetadata = resources_ns["WorkerMetadata"]
    parse_visible_cuda_devices = resources_ns["parse_visible_cuda_devices"]
    filter_gpus_by_cuda_visible_devices = resources_ns["filter_gpus_by_cuda_visible_devices"]
    get_gpus_upstream = resources_ns["_get_gpus"]
    get_cpu_count_upstream = resources_ns["_get_cpu_count"]

    specs_ns = load_cosmos_nodes(
        cosmos_file("pipelines/private/specs.py"),
        ["ExecutionMode", "StageSpec", "StreamingSpecificSpec", "DashboardSpec", "PipelineConfig",
         "JobInfo", "PipelineSpec", "WrappedStage", "StageAndParams",
         "make_actor_pool_stage_from_stage_spec", "validate_stage",
         "_DEFAULT_SLOTS_PER_ACTOR", "_DEFAULT_LOG_INTERVAL_S"],
        extra={"copy": copy, "enum": enum, "abc": abc, "multiprocessing": multiprocessing,
               "Generic": typing.Generic, "Any": Any, "Optional": typing.Optional,
               "Sequence": typing.Sequence, "T": TypeVar("T"), "V": TypeVar("V"),
               "VerbosityLevel": VerbosityLevel,
               "approx": SimpleNamespace(**{k: approx_ns[k] for k in
                                            ("float_eq", "float_gt", "float_lt", "float_gte",
                                             "float_lte", "is_almost_whole")}),
               "resources": SimpleNamespace(Resources=Resources, ClusterResources=ClusterResources,
                                            NodeInfo=resources_ns["NodeInfo"],
                                            WorkerMetadata=WorkerMetadata),
               "runtime_envs": runtime_envs_shim, "stage": stage_shim,
               "file_distribution": SimpleNamespace(DownloadRequest=object)})
    ExecutionMode = specs_ns["ExecutionMode"]
    StageSpec = specs_ns["StageSpec"]
    DashboardSpec = specs_ns["DashboardSpec"]
    PipelineConfig = specs_ns["PipelineConfig"]
    JobInfo = specs_ns["JobInfo"]
    PipelineSpec = specs_ns["PipelineSpec"]
    make_actor_pool_stage_from_stage_spec = specs_ns["make_actor_pool_stage_from_stage_spec"]

    class FakeResources:
        def __init__(self, gpus, text):
            self.gpus = gpus
            self._text = text

        def to_worker_shape(self, cluster_resources):
            return ("shape", self.gpus)

        def __str__(self):
            return self._text

        __repr__ = __str__

    def fake_stage(class_name, gpus, batch_size=1, resources_text="Resources()", env_info=None):
        stage = type(class_name, (), {})()
        stage.required_resources = FakeResources(gpus, resources_text)
        stage.stage_batch_size = batch_size
        stage.env_info = env_info
        return stage

    SPEC_FIELD_NAMES = ["num_workers", "num_workers_per_node", "num_setup_attempts_python",
                        "num_run_attempts_python", "ignore_failures", "reset_workers_on_failure",
                        "slots_per_actor", "worker_max_lifetime_m", "worker_restart_interval_m",
                        "max_setup_failure_percentage", "over_provision_factor"]
    OVERRIDE_FIELDS = ["num_setup_attempts_python", "num_run_attempts_python", "ignore_failures",
                       "reset_workers_on_failure", "slots_per_actor", "worker_max_lifetime_m",
                       "worker_restart_interval_m", "max_setup_failure_percentage"]
    ALL_NONE = {name: None for name in SPEC_FIELD_NAMES}

    def build_config(overrides):
        kwargs = dict(overrides)
        if "execution_mode" in kwargs:
            kwargs["execution_mode"] = ExecutionMode[kwargs["execution_mode"]]
        for key in ("actor_pool_verbosity_level", "monitoring_verbosity_level"):
            if key in kwargs:
                kwargs[key] = VerbosityLevel(kwargs[key])
        return PipelineConfig(**kwargs)

    def build_stage(fields, gpus=0.0, batch_size=1, resources_text="Resources()"):
        values = {name: fields.get(name) for name in SPEC_FIELD_NAMES}
        return StageSpec(stage=fake_stage(fields.get("class_name", "Stage"), gpus, batch_size,
                                          resources_text),
                         **values)

    # ---- utils/approx.py ----
    approx_fn_names = {"eq": "float_eq", "gt": "float_gt", "lt": "float_lt", "gte": "float_gte",
                       "lte": "float_lte", "almost-whole": "is_almost_whole"}
    approx_rows = [
        ("eq", 1.0, 1.0, None), ("eq", 1.0, 1.0000001, None), ("eq", 1.0, 1.000001, None),
        ("eq", 0.0, 0.0, None), ("gt", 1.0, 0.0, None), ("gt", 1.0, 1.0, None),
        ("gt", 1.0 + 1e-6, 1.0, None), ("lt", 0.0, 1.0, None), ("lt", 1.0, 1.0, None),
        ("gte", 1.0, 1.0, None), ("gte", 0.9999999, 1.0, None), ("lte", 1.0, 1.0, None),
        ("lte", 1.000001, 1.0, None), ("almost-whole", 2.0, 0.0, None),
        ("almost-whole", 2.1, 0.0, None), ("almost-whole", 0.9999995, 0.0, None),
        ("almost-whole", 3.0000015, 0.0, None), ("almost-whole", 2.05, 0.0, 0.1),
        ("eq", 1.0, 1.05, 0.1), ("gt", 1.0, 1.05, 0.1),
    ]
    approx_input = []
    for fn, a, b, epsilon in approx_rows:
        approx_input.append({"op": "cosmos-approx", "fn": fn, "a": a, "b": b, "epsilon": epsilon})
    approx_records = run_cpp(approx_input)
    for (fn, a, b, epsilon), record in zip(approx_rows, approx_records):
        upstream_fn = approx_ns[approx_fn_names[fn]]
        if fn == "almost-whole":
            expected = upstream_fn(a) if epsilon is None else upstream_fn(a, epsilon)
        else:
            expected = upstream_fn(a, b) if epsilon is None else upstream_fn(a, b, epsilon)
        assert record["result"] == expected, (fn, a, b, epsilon, record)

    # ---- specs.py: StageSpec.name ----
    name_rows = [("MyStage", None), ("MyStage", 0), ("MyStage", 7), ("AnotherStage", 123)]
    name_records = run_cpp([{"op": "cosmos-specs", "kind": "name", "stage": stage, "index": index}
                            for stage, index in name_rows])
    for (stage, index), record in zip(name_rows, name_records):
        spec = StageSpec(stage=fake_stage(stage, 0.0))
        assert record["name"] == spec.name(index), (stage, index, record)

    # ---- specs.py: StageSpec.validate ----
    validate_rows = [(None, None), (5, None), (None, 2.0), (0, 0.5), (5, 2.0), (12, 0.0)]
    validate_records = run_cpp([{"op": "cosmos-specs", "kind": "validate",
                                 "num_workers": num_workers,
                                 "num_workers_per_node": num_workers_per_node}
                                for num_workers, num_workers_per_node in validate_rows])
    for (num_workers, num_workers_per_node), record in zip(validate_rows, validate_records):
        spec = build_stage({"class_name": "V", "num_workers": num_workers,
                            "num_workers_per_node": num_workers_per_node})
        try:
            spec.validate(None)
        except ValueError as error:
            assert decode_error(record["error"]) == str(error), (num_workers, num_workers_per_node,
                                                                 record, str(error))
        else:
            assert record["error"] == "", (num_workers, num_workers_per_node, record)

    # ---- specs.py: StageSpec.override_with_pipeline_params ----
    override_rows = [
        ({}, {}),
        ({"slots_per_actor": 8}, {}),
        ({}, {"num_setup_attempts_python": 3, "num_run_attempts_python": 2,
              "ignore_failures": True, "reset_workers_on_failure": True, "slots_per_actor": 4,
              "worker_max_lifetime_m": 30, "worker_restart_interval_m": 10,
              "max_setup_failure_percentage": 50.0}),
        ({"num_setup_attempts_python": 9, "ignore_failures": False, "slots_per_actor": None},
         {"num_setup_attempts_python": 3, "ignore_failures": True, "slots_per_actor": 4,
          "max_setup_failure_percentage": None}),
        ({"max_setup_failure_percentage": 10.0}, {"max_setup_failure_percentage": 50.0}),
    ]
    override_records = run_cpp([{"op": "cosmos-specs", "kind": "override",
                                 "spec": {**ALL_NONE, **spec_fields}, "config": config_overrides}
                                for spec_fields, config_overrides in override_rows])
    for (spec_fields, config_overrides), record in zip(override_rows, override_records):
        spec = build_stage({"class_name": "O", **spec_fields})
        overridden = spec.override_with_pipeline_params(build_config(config_overrides))
        expected = {name: getattr(overridden, name) for name in OVERRIDE_FIELDS}
        assert record["fields"] == expected, (spec_fields, config_overrides, record, expected)

    # ---- specs.py: DashboardSpec.get_ip ----
    dashboard_rows = [8080, 0, 80, 65535]
    dashboard_records = run_cpp([{"op": "cosmos-specs", "kind": "dashboard", "port": port}
                                 for port in dashboard_rows])
    for port, record in zip(dashboard_rows, dashboard_records):
        assert record["ip"] == DashboardSpec(port=port).get_ip(), (port, record)

    # ---- specs.py: PipelineSpec.__str__ ----
    spec_str_rows = [
        {"config": {}, "job_info": None,
         "stages": [{"class_name": "MyStage", "resources": "Resources(cpus=2.0, gpus=1)",
                     **ALL_NONE}]},
        {"config": {"execution_mode": "BATCH", "slots_per_actor": 4,
                    "cpu_allocation_percentage": 0.8, "logging_interval_s": 30,
                    "actor_pool_verbosity_level": 2, "monitoring_verbosity_level": 0,
                    "ignore_failures": True, "enable_work_stealing": True,
                    "failures_return_nones": True, "return_last_stage_outputs": True,
                    "reset_workers_on_failure": True, "log_worker_allocation_layout": True,
                    "clear_cuda_visible_devices_on_cpu_actors": False,
                    "num_setup_attempts_python": 3, "num_run_attempts_python": 2,
                    "worker_max_lifetime_m": 15, "worker_restart_interval_m": 5,
                    "max_tasks_to_poll_per_chunk": 16, "max_setup_failure_percentage": 25.5},
         "job_info": {"pipeline_type": "ingest", "pipeline_version": "1.2",
                      "pipeline_mode": "streaming"},
         "stages": [
             {"class_name": "StageA", "resources": "r-a", "num_workers": 4,
              "num_run_attempts_python": 2, "reset_workers_on_failure": True,
              "worker_max_lifetime_m": 20, "over_provision_factor": 1.5, **ALL_NONE},
             {"class_name": "StageB", "resources": "r-b", **ALL_NONE},
         ]},
        # logging_interval_s keeps its int/float spelling in the repr (60 vs 60.0 vs 60.5)
        {"config": {"logging_interval_s": 60.5},
         "job_info": None,
         "stages": [{"class_name": "S", "resources": "r", **ALL_NONE}]},
        {"config": {"logging_interval_s": 60.0},
         "job_info": None,
         "stages": [{"class_name": "S", "resources": "r", **ALL_NONE}]},
    ]
    spec_str_records = run_cpp([{"op": "cosmos-specs", "kind": "spec-str", **row}
                                for row in spec_str_rows])
    for row, record in zip(spec_str_rows, spec_str_records):
        stages = [build_stage(stage, resources_text=stage["resources"])
                  for stage in row["stages"]]
        spec = PipelineSpec(input_data=[], stages=stages, config=build_config(row["config"]))
        if row["job_info"] is not None:
            spec.job_info = JobInfo(**row["job_info"])
        assert record["text"] == str(spec), (row, record, str(spec))

    # ---- specs.py: make_actor_pool_stage_from_stage_spec ----
    actor_pool_full = {"class_name": "PoolStage", "num_workers": None,
                       "num_workers_per_node": None, "num_setup_attempts_python": 2,
                       "num_run_attempts_python": 3, "ignore_failures": True,
                       "reset_workers_on_failure": False, "slots_per_actor": 2,
                       "worker_max_lifetime_m": 0, "worker_restart_interval_m": 1,
                       "max_setup_failure_percentage": None, "over_provision_factor": None}
    actor_pool_rows = [
        {"clear_cuda": True, "stage_idx": 0, "gpus": 1.0, "batch": 1, "spec": actor_pool_full},
        {"clear_cuda": False, "stage_idx": 3, "gpus": 0.0, "batch": 5, "spec": actor_pool_full},
        {"clear_cuda": True, "stage_idx": 12, "gpus": 0.0, "batch": 1, "spec": actor_pool_full},
        {"clear_cuda": True, "stage_idx": 1, "gpus": 0.5, "batch": 2, "spec": actor_pool_full},
        {"clear_cuda": False, "stage_idx": 1, "gpus": 1e-7, "batch": 1, "spec": actor_pool_full},
        {"clear_cuda": True, "stage_idx": 2, "gpus": 2, "batch": 1,
         "spec": {**actor_pool_full, "slots_per_actor": None}},
        {"clear_cuda": True, "stage_idx": 2, "gpus": 1.0, "batch": 1,
         "spec": {**actor_pool_full, "ignore_failures": None,
                  "reset_workers_on_failure": None}},
    ]
    actor_pool_records = run_cpp([{"op": "cosmos-specs", "kind": "actor-pool", **row}
                                  for row in actor_pool_rows])
    for row, record in zip(actor_pool_rows, actor_pool_records):
        spec = build_stage(row["spec"], gpus=row["gpus"], batch_size=row["batch"])
        config = PipelineConfig(clear_cuda_visible_devices_on_cpu_actors=row["clear_cuda"])
        try:
            result = make_actor_pool_stage_from_stage_spec(config, spec, row["stage_idx"], None)
        except AssertionError:
            assert record["name"] is None and record["modify"] is None, (row, record)
            assert decode_error(record["error"]) == "", (row, record)
            continue
        assert decode_error(record["error"]) is None, (row, record)
        assert record["name"] == result.params.name, (row, record)
        assert record["modify"] == result.params.modify_cuda_visible_devices_env_var, (row, record)

    # ---- resources.py: parse_visible_cuda_devices ----
    U0 = "3b7c8a10-1234-5678-9abc-def012345678"
    U1 = "aaaaaaaa-1111-2222-3333-444444444444"
    U2 = "0f0f0f0f-aaaa-bbbb-cccc-dddddddddddd"
    U3 = "99999999-8888-7777-6666-555555555555"

    def serialize_tokens(parsed):
        if parsed is None:
            return None
        out = []
        for token in parsed:
            if isinstance(token, int):
                out.append(["int", token])
            elif isinstance(token, uuid.UUID):
                out.append(["uuid", str(token)])
            else:
                out.append(["prefix", token])
        return out

    parse_cvd_rows = [
        None, "", "0,1,2", " 0 , 2 ", "GPU-3b7c,3b7c", f"GPU-{U0}", U1.upper().replace("-", ""),
        "3B7C8A10-1234-5678-9ABC-DEF012345678", "{3b7c8a10-1234-5678-9abc-def012345678}",
        "urn:uuid:3b7c8a10-1234-5678-9abc-def012345678", "0x" + U2.replace("-", "")[:30],
        "-" + U2.replace("-", "")[:31], "1_0", "+2", "-1", "0,x", "0,,3", "GPU-", "GPU-,0",
        # int() accepts Unicode Nd digits and rejects hex spellings; "0x1A" falls
        # through int and uuid to a short-prefix token.
        "٣４", "0x1A",
    ]
    parse_cvd_records = run_cpp([{"op": "cosmos-resources", "kind": "parse-cvd", "cvd": cvd}
                                 for cvd in parse_cvd_rows])
    for cvd, record in zip(parse_cvd_rows, parse_cvd_records):
        try:
            expected = parse_visible_cuda_devices(cvd)
        except ValueError as error:
            assert record["tokens"] is None, (cvd, record)
            assert decode_error(record["error"]) == str(error), (cvd, record, str(error))
            continue
        assert record["error"] == "", (cvd, record)
        assert record["tokens"] == serialize_tokens(expected), (cvd, record, expected)

    # ---- resources.py: filter_gpus_by_cuda_visible_devices ----
    all_gpus = [{"index": 0, "uuid": U0, "name": "a"}, {"index": 1, "uuid": U1, "name": "b"},
                {"index": 2, "uuid": U2, "name": "c"}, {"index": 3, "uuid": U3, "name": "d"}]
    filter_rows = [
        {"gpus": all_gpus, "cvd": None},
        {"gpus": all_gpus, "cvd": "0,2"},
        {"gpus": all_gpus, "cvd": f"GPU-{U1}"},
        {"gpus": all_gpus, "cvd": "aaaa"},
        {"gpus": all_gpus, "cvd": "GPU-aaaa"},
        {"gpus": all_gpus, "cvd": "AAAA"},
        {"gpus": all_gpus, "cvd": "0,GPU-3b7c"},
        {"gpus": all_gpus, "cvd": "GPU-"},
    ]
    filter_records = run_cpp([{"op": "cosmos-resources", "kind": "filter-gpus", **row}
                              for row in filter_rows])
    for row, record in zip(filter_rows, filter_records):
        gpus = [GpuInfo(index=g["index"], name=g["name"], uuid_=uuid.UUID(g["uuid"]))
                for g in row["gpus"]]
        try:
            expected = filter_gpus_by_cuda_visible_devices(gpus, row["cvd"])
        except ValueError as error:
            assert record["indices"] is None, (row, record)
            assert decode_error(record["error"]) == str(error), (row, record, str(error))
            continue
        assert record["error"] == "", (row, record)
        assert record["indices"] == [g.index for g in expected], (row, record, expected)

    # ---- resources.py: _get_gpus / _get_cpu_count ----
    get_gpus_rows = [
        {"gpus": [3, 1, 2], "ray_gpus": None},
        {"gpus": [3, 1, 2], "ray_gpus": 2.0},
        {"gpus": [0, 1], "ray_gpus": 0.0},
        {"gpus": [0], "ray_gpus": 5.0},
        {"gpus": [], "ray_gpus": None},
    ]
    get_gpus_records = run_cpp([{"op": "cosmos-resources", "kind": "get-gpus",
                                 "gpus": [{"index": i, "uuid": U0} for i in row["gpus"]],
                                 "ray_gpus": row["ray_gpus"]}
                                for row in get_gpus_rows])
    for row, record in zip(get_gpus_rows, get_gpus_records):
        from_node = ResourceInfoFromNode(
            node_id="n", cpus=8,
            gpus=[GpuInfo(index=i, name="g", uuid_=uuid.UUID(U0)) for i in row["gpus"]])
        from_ray = ResourceInfoFromRay(node_id="n", cpus=None, gpus=row["ray_gpus"])
        expected = get_gpus_upstream(from_ray, from_node)
        assert record["indices"] == [g.index for g in expected], (row, record, expected)

    get_cpu_rows = [
        {"ray_cpus": None, "ray_cpus_is_float": True, "node_cpus": 16},
        {"ray_cpus": 8.0, "ray_cpus_is_float": True, "node_cpus": 16},
        {"ray_cpus": 8, "ray_cpus_is_float": False, "node_cpus": 16},
        {"ray_cpus": 0.0, "ray_cpus_is_float": True, "node_cpus": 16},
        {"ray_cpus": -4.0, "ray_cpus_is_float": True, "node_cpus": 16},
        {"ray_cpus": 96.7, "ray_cpus_is_float": True, "node_cpus": 32},
    ]
    get_cpu_records = run_cpp([{"op": "cosmos-resources", "kind": "get-cpu-count", **row}
                               for row in get_cpu_rows])
    for row, record in zip(get_cpu_rows, get_cpu_records):
        from_node = ResourceInfoFromNode(node_id="n", cpus=row["node_cpus"], gpus=[])
        from_ray = ResourceInfoFromRay(node_id="n", cpus=row["ray_cpus"], gpus=None)
        assert record["cpus"] == get_cpu_count_upstream(from_ray, from_node), (row, record)

    # ---- resources.py: PoolOfResources / Resources / ClusterResources ----
    def pool_record(pool):
        return {"cpus": pool.cpus, "gpus": pool.gpus}

    pool_rows = [
        ("pool-add", {"a": {"cpus": 1.5, "gpus": 2.0}, "b": {"cpus": 0.5, "gpus": 1.0}},
         PoolOfResources(cpus=1.5, gpus=2.0).add(PoolOfResources(cpus=0.5, gpus=1.0))),
        ("pool-multiply", {"pool": {"cpus": 1.5, "gpus": 2.0}, "factor": 3},
         PoolOfResources(cpus=1.5, gpus=2.0).multiply_by(3)),
        ("to-pool", {"cpus": 2.0, "gpus": 1}, Resources(cpus=2.0, gpus=1).to_pool()),
        ("total-pool", {"nodes": [{"total_cpus": 8.0, "num_gpus": 2},
                                  {"total_cpus": 8.0, "num_gpus": 4}]},
         ClusterResources(nodes={
             "n0": NodeResources(used_cpus=0.0, total_cpus=8.0,
                                 gpus=[GpuResources(index=0, uuid_=uuid.UUID(U0),
                                                    used_fraction=0.0),
                                       GpuResources(index=1, uuid_=uuid.UUID(U1),
                                                    used_fraction=0.0)],
                                 name="n0"),
             "n1": NodeResources(used_cpus=0.0, total_cpus=8.0,
                                 gpus=[GpuResources(index=0, uuid_=uuid.UUID(U2),
                                                    used_fraction=0.0),
                                       GpuResources(index=1, uuid_=uuid.UUID(U0),
                                                    used_fraction=0.0),
                                       GpuResources(index=2, uuid_=uuid.UUID(U1),
                                                    used_fraction=0.0),
                                       GpuResources(index=3, uuid_=uuid.UUID(U3),
                                                    used_fraction=0.0)],
                                 name="n1"),
         }).total_pool()),
    ]
    pool_records = run_cpp([{"op": "cosmos-resources", "kind": kind, **fields}
                            for kind, fields, _ in pool_rows])
    for (kind, fields, expected), record in zip(pool_rows, pool_records):
        assert record["pool"] == pool_record(expected), (kind, fields, record, pool_record(expected))

    to_dict_rows = [(2.0, 1), (0.0, 0.5)]
    to_dict_records = run_cpp([{"op": "cosmos-resources", "kind": "to-dict", "cpus": cpus,
                                "gpus": gpus} for cpus, gpus in to_dict_rows])
    for (cpus, gpus), record in zip(to_dict_rows, to_dict_records):
        expected = Resources(cpus=cpus, gpus=gpus).to_dict()
        assert record["entries"] == [[key, value] for key, value in expected.items()], \
            (cpus, gpus, record)

    # ---- resources.py: DistributedExecutionParams env roundtrip ----
    dist_rows = [
        {"env": [["RANK", "0"], ["WORLD_SIZE", "8"], ["LOCAL_RANK", "1"],
                 ["MASTER_ADDR", "10.0.0.1"], ["MASTER_PORT", "29500"]]},
        {"env": [["RANK", "1_0"], ["WORLD_SIZE", "2"], ["LOCAL_RANK", "0"],
                 ["MASTER_ADDR", "h"], ["MASTER_PORT", "0"]]},
        {"env": [["RANK", "0"], ["WORLD_SIZE", "2"], ["LOCAL_RANK", "0"],
                 ["MASTER_PORT", "29500"]]},
        {"env": [["RANK", "abc"], ["WORLD_SIZE", "2"], ["LOCAL_RANK", "0"],
                 ["MASTER_ADDR", "h"], ["MASTER_PORT", "29500"]]},
    ]
    dist_records = run_cpp([{"op": "cosmos-resources", "kind": "dist-roundtrip", **row}
                            for row in dist_rows])
    for row, record in zip(dist_rows, dist_records):
        env = {key: value for key, value in row["env"]}
        try:
            params = DistributedExecutionParams.from_env_vars(env)
        except (KeyError, ValueError) as error:
            assert record["env"] is None, (row, record)
            assert decode_error(record["error"]) == str(error), (row, record, str(error))
            continue
        assert record["error"] == "", (row, record)
        expected = params.to_env_var_dict()
        assert record["env"] == [[key, value] for key, value in expected.items()], \
            (row, record, expected)

    # ---- resources.py: WorkerMetadata ----
    worker_meta_rows = [
        {"rank": 0, "world_size": 8, "local_rank": 1, "master_addr": "10.0.0.1",
         "master_port": 29500},
        {"rank": 0, "world_size": 8, "local_rank": None, "master_addr": "10.0.0.1",
         "master_port": 29500},
        {"rank": None, "world_size": 8, "local_rank": 1, "master_addr": None,
         "master_port": None},
    ]
    worker_meta_records = run_cpp([{"op": "cosmos-resources", "kind": "worker-meta", **row}
                                   for row in worker_meta_rows])
    for row, record in zip(worker_meta_rows, worker_meta_records):
        metadata = WorkerMetadata(
            worker_id="w", worker_group_id="g",
            allocation=WorkerResources(node="n", cpus=1.0, gpus=[]),
            should_set_cuda_visible_devices=False,
            world_size=row["world_size"], local_rank=row["local_rank"], rank=row["rank"],
            rendevous_params=(NcclRendevousParams(master_addr=row["master_addr"],
                                                  master_port=row["master_port"])
                              if row["master_addr"] is not None else None))
        expected = metadata.distributed_execution_params
        if expected is None:
            assert record["params"] is None, (row, record)
        else:
            assert record["params"] == {"rank": expected.rank, "world_size": expected.world_size,
                                        "local_rank": expected.local_rank,
                                        "master_addr": expected.master_addr,
                                        "master_port": expected.master_port}, (row, record)

    (dummy_record,) = run_cpp([{"op": "cosmos-resources", "kind": "worker-meta-dummy"}])
    dummy = WorkerMetadata.make_dummy()
    assert dummy_record["worker_id"] == dummy.worker_id
    assert dummy_record["worker_group_id"] == dummy.worker_group_id
    assert dummy_record["node"] == dummy.allocation.node
    assert dummy_record["cpus"] == dummy.allocation.cpus
    assert dummy_record["should_set"] == dummy.should_set_cuda_visible_devices


def compare_stages_text_modules():
    """Differential parity for the pure stages/text modules/utils/modifier ports:
    modules/{splitter,joiner,add_id}.py, utils/text_utils.py, utils/constants.py and
    modifiers/modifier.py normalization. Upstream stages run through pandas."""
    package = root.parents[1]

    def run_cpp(rows):
        result = subprocess.run([sys.argv[2], "pipeline"], input=encode(rows),
                                capture_output=True, text=True, encoding="utf-8")
        assert result.returncode == 0, result.stderr
        return records(result.stdout)

    def decode_error(value):
        if isinstance(value, str) and value.startswith("\x01ERR "):
            return value[len("\x01ERR "):]
        return None

    def load_nodes(path, names, extra):
        tree = ast.parse(Path(path).read_text())
        nodes = [node for node in tree.body
                 if isinstance(node, (ast.FunctionDef, ast.ClassDef)) and node.name in names]
        namespace = dict(extra)
        module = ast.Module(body=nodes, type_ignores=[])
        ast.fix_missing_locations(module)
        exec(compile(module, str(path), "exec"), namespace)
        return namespace

    def df_to_records(df):
        out = []
        for record in df.to_dict("records"):
            row = {}
            for key, value in record.items():
                if value is None or (isinstance(value, float) and math.isnan(value)):
                    row[key] = None
                else:
                    row[key] = value
            out.append(row)
        return out

    stage_ns = {"dataclass": dataclass, "logger": logger, "pd": pd,
                "ProcessingStage": ProcessingStage, "DocumentBatch": DocumentBatch}
    splitter_ns = load_nodes(package / "stages/text/modules/splitter.py", ["DocumentSplitter"], stage_ns)
    joiner_ns = load_nodes(package / "stages/text/modules/joiner.py", ["DocumentJoiner"], stage_ns)
    add_id_ns = load_nodes(package / "stages/text/modules/add_id.py", ["AddId"], stage_ns)

    def make_batch(columns, rows):
        data = []
        for i, row in enumerate(rows):
            entry = dict(row)
            for column in columns:
                entry.setdefault(column, None)
            data.append(entry)
        return DocumentBatch("test", pd.DataFrame(data))

    def batch_columns_of(columns, rows):
        return columns

    # ---- modules/splitter.py ----
    splitter_cases = [
        {"separator": "\n\n", "text_field": "text", "segment_id_field": "segment_id",
         "columns": ["id", "text"],
         "rows": [{"id": 1, "text": "Hello\n\nWorld"}, {"id": 2, "text": "a\n\n\n\nb"},
                  {"id": 3, "text": ""}, {"id": 4, "text": None}]},
        {"separator": "||", "text_field": "body", "segment_id_field": "seg",
         "columns": ["body"],
         "rows": [{"body": "x||y||"}, {"body": "no-sep"}, {"body": "||lead"}]},
        {"separator": ".", "text_field": "text", "segment_id_field": "segment_id",
         "columns": ["text"],
         "rows": [{"text": "a.b.c"}]},
    ]
    splitter_records = run_cpp([{"op": "document-splitter", **case} for case in splitter_cases])
    for case, record in zip(splitter_cases, splitter_records):
        stage = splitter_ns["DocumentSplitter"](separator=case["separator"],
                                                text_field=case["text_field"],
                                                segment_id_field=case["segment_id_field"])
        result = stage.process(make_batch(case["columns"], case["rows"]))
        assert record["rows"] == df_to_records(result.data), (case, record)
    (splitter_error,) = run_cpp([{"op": "document-splitter", "separator": "",
                                  "text_field": "text", "segment_id_field": "segment_id",
                                  "columns": ["text"], "rows": [{"text": "a"}]}])
    try:
        splitter_ns["DocumentSplitter"](separator="").process(make_batch(["text"], [{"text": "a"}]))
    except ValueError as error:
        # Harness-level op failures surface as the plain message (no \x01ERR sentinel).
        assert splitter_error["error"] == str(error), splitter_error
    else:
        raise AssertionError("empty separator must fail")

    # ---- modules/joiner.py ----
    joiner_base = {"separator": "\n\n", "text_field": "text", "segment_id_field": "segment_id",
                   "document_id_field": "id", "drop": True, "has_max_length": False,
                   "max_length": None, "has_length_field": False, "length_field": None}
    joiner_cases = [
        # unsorted input; other columns keep the first segment-sorted occurrence
        {**joiner_base,
         "columns": ["id", "text", "segment_id", "meta"],
         "rows": [{"id": 2, "text": "c", "segment_id": 2, "meta": "m2"},
                  {"id": 1, "text": "a", "segment_id": 0, "meta": "m1"},
                  {"id": 2, "text": "b", "segment_id": 1, "meta": "m2b"},
                  {"id": 1, "text": "b", "segment_id": 1, "meta": "m1b"}]},
        # string document ids sort lexicographically
        {**joiner_base, "columns": ["id", "text", "segment_id"],
         "rows": [{"id": "b", "text": "x", "segment_id": 0},
                  {"id": "a", "text": "y", "segment_id": 0}]},
        # mixed int/float ids compare exactly at the 2^53 boundary: the float
        # 9007199254740992.0 sorts before the int 9007199254740993 even though both
        # collapse to the same double (input is deliberately in reverse order)
        {**joiner_base, "columns": ["id", "text", "segment_id"],
         "rows": [{"id": 9007199254740993, "text": "x", "segment_id": 0},
                  {"id": 9007199254740992.0, "text": "y", "segment_id": 0}]},
        # keep the segment id column
        {**joiner_base, "drop": False, "columns": ["id", "text", "segment_id"],
         "rows": [{"id": 1, "text": "a", "segment_id": 0},
                  {"id": 1, "text": "b", "segment_id": 1}]},
        # astype(str) conversion of non-string texts
        {**joiner_base, "columns": ["id", "text", "segment_id"],
         "rows": [{"id": 1, "text": "a", "segment_id": 0},
                  {"id": 1, "text": 2, "segment_id": 1},
                  {"id": 1, "text": 1.5, "segment_id": 2},
                  {"id": 1, "text": True, "segment_id": 3},
                  {"id": 1, "text": None, "segment_id": 4}]},
        # max_length accumulator: fits exactly, boundary commit
        {**joiner_base, "has_max_length": True, "max_length": 10, "has_length_field": True,
         "length_field": "len", "columns": ["id", "text", "segment_id", "len"],
         "rows": [{"id": 1, "text": "aa", "segment_id": 0, "len": 2},
                  {"id": 1, "text": "bb", "segment_id": 1, "len": 2},
                  {"id": 1, "text": "cc", "segment_id": 2, "len": 2},
                  {"id": 1, "text": "dd", "segment_id": 3, "len": 2},
                  {"id": 2, "text": "ee", "segment_id": 0, "len": 2},
                  {"id": 2, "text": "ff", "segment_id": 1, "len": 2}]},
        # float lengths accumulate as floats
        {**joiner_base, "has_max_length": True, "max_length": 6, "has_length_field": True,
         "length_field": "len", "columns": ["id", "text", "segment_id", "len"],
         "rows": [{"id": 1, "text": "aa", "segment_id": 0, "len": 2.5},
                  {"id": 1, "text": "bb", "segment_id": 1, "len": 2}]},
        # missing segment ids sort last
        {**joiner_base, "columns": ["id", "text", "segment_id"],
         "rows": [{"id": 1, "text": "a", "segment_id": 1},
                  {"id": 1, "text": "first", "segment_id": 0},
                  {"id": 1, "text": "last"}]},
        # a lone null text segment commits as null under max_length
        {**joiner_base, "has_max_length": True, "max_length": 5, "has_length_field": True,
         "length_field": "len", "columns": ["id", "text", "segment_id", "len"],
         "rows": [{"id": 1, "text": None, "segment_id": 0, "len": 2}]},
        # numeric text column: pandas float dtype renders nulls "nan" via astype(str)
        {**joiner_base, "columns": ["id", "text", "segment_id"],
         "rows": [{"id": 1, "text": 1.5, "segment_id": 0},
                  {"id": 1, "text": None, "segment_id": 1}]},
        # int text column promotes to float64 with NaN: ints render as "5.0"
        {**joiner_base, "columns": ["id", "text", "segment_id"],
         "rows": [{"id": 1, "text": 5, "segment_id": 0},
                  {"id": 1, "text": None, "segment_id": 1}]},
        # string segment ids sort lexicographically (homogeneous keys)
        {**joiner_base, "columns": ["id", "text", "segment_id"],
         "rows": [{"id": 1, "text": "c", "segment_id": "b"},
                  {"id": 1, "text": "a", "segment_id": "A"},
                  {"id": 1, "text": "b", "segment_id": "a"}]},
        # groupby dropna: rows with a missing/null document id are dropped
        {**joiner_base, "columns": ["id", "text", "segment_id"],
         "rows": [{"id": None, "text": "x", "segment_id": 0},
                  {"id": 1, "text": "a", "segment_id": 0},
                  {"id": None, "text": "y", "segment_id": 1},
                  {"id": 1, "text": "b", "segment_id": 1}]},
        # groupby orders mixed-type keys without raising: numbers first, then strings
        {**joiner_base, "columns": ["id", "text", "segment_id"],
         "rows": [{"id": "a", "text": "x", "segment_id": 0},
                  {"id": 1, "text": "y", "segment_id": 1}]},
        # pandas "first" aggregation: the first non-null value wins over a leading null
        {**joiner_base, "columns": ["id", "text", "segment_id", "meta"],
         "rows": [{"id": 1, "text": "a", "segment_id": 0, "meta": None},
                  {"id": 1, "text": "b", "segment_id": 1, "meta": "m"}]},
        # max_length path commits a lone non-string text as its raw value
        {**joiner_base, "has_max_length": True, "max_length": 100, "has_length_field": True,
         "length_field": "len", "columns": ["id", "text", "segment_id", "len"],
         "rows": [{"id": 1, "text": 5, "segment_id": 0, "len": 2}]},
        # a null length is NaN upstream: the proposal never fits, so the segment
        # commits alone with a null length
        {**joiner_base, "has_max_length": True, "max_length": 100, "has_length_field": True,
         "length_field": "len", "columns": ["id", "text", "segment_id", "len"],
         "rows": [{"id": 1, "text": "a", "segment_id": 0, "len": None},
                  {"id": 1, "text": "b", "segment_id": 1, "len": 2}]},
    ]
    joiner_records = run_cpp([{"op": "document-joiner", **case} for case in joiner_cases])
    for case, record in zip(joiner_cases, joiner_records):
        kwargs = {"separator": case["separator"], "text_field": case["text_field"],
                  "segment_id_field": case["segment_id_field"],
                  "document_id_field": case["document_id_field"],
                  "drop_segment_id_field": case["drop"]}
        if case["has_max_length"]:
            kwargs["max_length"] = case["max_length"]
            kwargs["length_field"] = case["length_field"]
        stage = joiner_ns["DocumentJoiner"](**kwargs)
        result = stage.process(make_batch(case["columns"], case["rows"]))
        assert record["rows"] == df_to_records(result.data), (case, record)

    joiner_error_cases = [
        ({**joiner_base, "has_max_length": True, "max_length": 5, "has_length_field": False,
          "length_field": None, "columns": ["id"], "rows": [{"id": 1}]},
         "max_length is specified but length_field is not"),
        ({**joiner_base, "has_max_length": False, "max_length": None, "has_length_field": True,
          "length_field": "len", "columns": ["id"], "rows": [{"id": 1}]},
         "length_field is specified but max_length is not"),
        # concatenating a null accumulator text raises the Python TypeError
        ({**joiner_base, "has_max_length": True, "max_length": 100, "has_length_field": True,
          "length_field": "len", "columns": ["id", "text", "segment_id", "len"],
          "rows": [{"id": 1, "text": None, "segment_id": 0, "len": 2},
                   {"id": 1, "text": "b", "segment_id": 1, "len": 2}]},
         "unsupported operand type(s) for +: 'NoneType' and 'str'"),
        ({**joiner_base, "has_max_length": True, "max_length": 100, "has_length_field": True,
          "length_field": "len", "columns": ["id", "text", "segment_id", "len"],
          "rows": [{"id": 1, "text": "a", "segment_id": 0, "len": 2},
                   {"id": 1, "text": None, "segment_id": 1, "len": 2}]},
         "unsupported operand type(s) for +: 'str' and 'NoneType'"),
        # single-column sort_values(segment_id) raises on mixed-type segment ids,
        # listing the later element's type first (numpy comparison order)
        ({**joiner_base, "columns": ["id", "text", "segment_id"],
          "rows": [{"id": 1, "text": "x", "segment_id": "a"},
                   {"id": 1, "text": "y", "segment_id": 1}]},
         "'<' not supported between instances of 'int' and 'str'"),
        # missing columns raise pandas KeyError (str(KeyError) is the field repr);
        # sort_values(segment_id) is touched before groupby(document_id)
        ({**joiner_base, "columns": ["id", "text"],
          "rows": [{"id": 1, "text": "a"}]}, "'segment_id'"),
        ({**joiner_base, "columns": ["text", "segment_id"],
          "rows": [{"text": "a", "segment_id": 0}]}, "'id'"),
        ({**joiner_base, "columns": ["id", "segment_id"],
          "rows": [{"id": 1, "segment_id": 0}]}, "'text'"),
        ({**joiner_base, "has_max_length": True, "max_length": 100, "has_length_field": True,
          "length_field": "len", "columns": ["id", "text", "segment_id"],
          "rows": [{"id": 1, "text": "a", "segment_id": 0}]}, "'len'"),
        # concatenating a non-string accumulator text raises the Python TypeError
        ({**joiner_base, "has_max_length": True, "max_length": 100, "has_length_field": True,
          "length_field": "len", "columns": ["id", "text", "segment_id", "len"],
          "rows": [{"id": 1, "text": 5, "segment_id": 0, "len": 2},
                   {"id": 1, "text": "b", "segment_id": 1, "len": 2}]},
         "unsupported operand type(s) for +: 'int' and 'str'"),
    ]
    joiner_error_records = run_cpp([{"op": "document-joiner", **case}
                                    for case, _ in joiner_error_cases])
    for (case, expected_message), record in zip(joiner_error_cases, joiner_error_records):
        assert record["error"] == expected_message, (case, record)

    # ---- modules/add_id.py ----
    add_id_cases = [
        {"id_field": "uid", "id_prefix": None, "overwrite": False, "columns": ["text"],
         "row_count": 3, "task_id": "abc"},
        {"id_field": "uid", "id_prefix": "pre", "overwrite": False, "columns": ["text"],
         "row_count": 2, "task_id": "abc"},
        {"id_field": "uid", "id_prefix": None, "overwrite": True, "columns": ["uid", "text"],
         "row_count": 1, "task_id": "xyz"},
    ]
    add_id_records = run_cpp([{"op": "add-id", **case} for case in add_id_cases])
    for case, record in zip(add_id_cases, add_id_records):
        rows = [{"text": f"t{i}"} for i in range(case["row_count"])]
        if "uid" in case["columns"]:
            rows = [{"uid": "old", **row} for row in rows]
        stage = add_id_ns["AddId"](id_field=case["id_field"], id_prefix=case["id_prefix"],
                                   overwrite=case["overwrite"])
        batch = DocumentBatch("test", pd.DataFrame(rows))
        batch.task_id = case["task_id"]
        result = stage.process(batch)
        expected_ids = result.to_pandas()["uid"].tolist()
        assert record["ids"] == expected_ids, (case, record)
    (add_id_error,) = run_cpp([{"op": "add-id", "id_field": "uid", "id_prefix": None,
                                "overwrite": False, "columns": ["uid"], "row_count": 1,
                                "task_id": "abc"}])
    try:
        add_id_ns["AddId"](id_field="uid").process(
            DocumentBatch("test", pd.DataFrame([{"uid": "old"}])))
    except ValueError as error:
        assert add_id_error["error"] == str(error), add_id_error
    else:
        raise AssertionError("existing column without overwrite must fail")

    # ---- modifiers/modifier.py field normalization ----
    class FakeDocumentModifier:
        def __init__(self, name):
            self.name = name

    def named_callable(name):
        def fn(*args, **kwargs):
            return None
        fn.__name__ = name
        return fn

    modifier_ns = load_nodes(
        package / "stages/text/modifiers/modifier.py",
        ["_modifier_name", "_get_modifier_stage_name", "_validate_and_normalize_modifiers",
         "_normalize_input_fields", "_normalize_output_fields"],
        extra={"dataclass": dataclass, "DocumentModifier": FakeDocumentModifier,
               "Callable": Callable})

    def original_input(kind, grouped):
        if kind == -1:
            return None
        if kind == 0:
            return grouped[0][0]
        if kind == 1:
            return [g[0] for g in grouped]
        return [list(g) for g in grouped]

    def original_output(kind, fields, present):
        if kind == 0:
            return None
        if kind == 1:
            return fields[0]
        return [name if ok else None for name, ok in zip(fields, present)]

    # (modifier specs [(name, is_doc_modifier)], input_kind, grouped inputs, output_kind,
    #  output fields, output present)
    modifier_cases = [
        ([("redact", True)], 0, [["text"]], 0, [], []),
        ([("redact", True), ("censor", False)], 1, [["text"], ["body"]], 0, [], []),
        ([("redact", True), ("censor", False)], 1, [["text"]], 0, [], []),
        ([("redact", True)], 0, [["text"]], 1, ["out"], [True]),
        ([("redact", True), ("censor", False)], 2, [["a", "b"], ["c"]], 1, ["out"], [True]),
        ([("redact", True), ("censor", False)], 2, [["a", "b"]], 2, [None], [False]),
        ([("redact", True), ("censor", False)], 2, [["a", "b"], ["c"]], 2,
         ["o1", None], [True, False]),
        ([("redact", True), ("censor", False)], 1, [["a"], ["b"], ["c"]], 0, [], []),  # error
        ([("redact", True), ("censor", False)], 2, [["a"], ["b"], ["c"]], 0, [], []),  # error
        ([], 0, [["text"]], 0, [], []),  # error: empty modifiers
        ([("redact", True)], -1, [], 0, [], []),  # error: None input
        ([("redact", True), ("censor", False)], 2, [["a", "b"], ["c"]], 0, [], []),  # error
        ([("redact", True), ("censor", False)], 1, [["a"], ["b"]], 2, ["o1", "o2", "o3"],  # error
         [True, True, True]),
        ([("redact", True)], 2, [["a", "b"]], 2, [None], [False]),  # error: in-place multi-input
        # trailing success case: the harness writes all records of a batch with the last
        # record's columns, so a batch must not end with an error row
        ([("redact", True), ("censor", False)], 1, [["text"], ["body"]], 0, [], []),
    ]
    modifier_records = run_cpp([
        {"op": "modifier-norm",
         "modifiers": [name for name, _ in specs],
         "input_kind": input_kind, "input_fields": grouped,
         "output_kind": output_kind, "output_fields": output_fields,
         "output_present": present}
        for specs, input_kind, grouped, output_kind, output_fields, present in modifier_cases])
    for case, record in zip(modifier_cases, modifier_records):
        specs, input_kind, grouped, output_kind, output_fields, present = case
        modifiers = [FakeDocumentModifier(name) if is_doc else named_callable(name)
                     for name, is_doc in specs]
        upstream_input = original_input(input_kind, grouped)
        upstream_output = original_output(output_kind, output_fields, present)
        try:
            normalized = modifier_ns["_validate_and_normalize_modifiers"](modifiers, upstream_input)
            norm_in = modifier_ns["_normalize_input_fields"](upstream_input, normalized)
            norm_out = modifier_ns["_normalize_output_fields"](upstream_output, norm_in, normalized)
            stage_name = modifier_ns["_get_modifier_stage_name"](normalized)
        except (ValueError, TypeError) as error:
            # In this mixed batch an error row is not the last row, so its message is not
            # observable here (see the all-error batch below); error rows arrive as
            # {"error": null}. Success rows keep their columns because the batch ends with
            # a success case.
            assert record.get("error") is None, (case, record, str(error))
            continue
        assert record["stage_name"] == stage_name, (case, record)
        assert record["input_fields"] == [list(g) for g in norm_in], (case, record)
        assert record["output_fields"] == list(norm_out), (case, record)

    # All-error batch: uniform columns so every message is observable.
    modifier_error_cases = [
        ([("redact", True), ("censor", False)], 1, [["a"], ["b"], ["c"]], 0, [], []),
        ([("redact", True), ("censor", False)], 2, [["a"], ["b"], ["c"]], 0, [], []),
        ([], 0, [["text"]], 0, [], []),
        ([("redact", True)], -1, [], 0, [], []),
        ([("redact", True), ("censor", False)], 2, [["a", "b"], ["c"]], 0, [], []),
        ([("redact", True), ("censor", False)], 1, [["a"], ["b"]], 2,
         ["o1", "o2", "o3"], [True, True, True]),
        ([("redact", True)], 2, [["a", "b"]], 2, [None], [False]),
    ]
    modifier_error_records = run_cpp([
        {"op": "modifier-norm",
         "modifiers": [name for name, _ in specs],
         "input_kind": input_kind, "input_fields": grouped,
         "output_kind": output_kind, "output_fields": output_fields,
         "output_present": present}
        for specs, input_kind, grouped, output_kind, output_fields, present in modifier_error_cases])
    for case, record in zip(modifier_error_cases, modifier_error_records):
        specs, input_kind, grouped, output_kind, output_fields, present = case
        modifiers = [FakeDocumentModifier(name) if is_doc else named_callable(name)
                     for name, is_doc in specs]
        upstream_input = original_input(input_kind, grouped)
        upstream_output = original_output(output_kind, output_fields, present)
        try:
            normalized = modifier_ns["_validate_and_normalize_modifiers"](modifiers, upstream_input)
            norm_in = modifier_ns["_normalize_input_fields"](upstream_input, normalized)
            modifier_ns["_normalize_output_fields"](upstream_output, norm_in, normalized)
        except (ValueError, TypeError) as error:
            assert record["error"] == str(error), (case, record, str(error))
        else:
            assert "error" not in record or record["error"] is None, (case, record)

    # ---- utils/text_utils.py ----
    import string as string_module

    text_utils_ns = load_nodes(
        package / "stages/text/utils/text_utils.py",
        ["get_paragraphs", "get_sentences", "get_ngrams",
         "is_paragraph_indices_in_top_or_bottom_only", "remove_punctuation", "get_words"],
        extra={"string": string_module})

    paragraph_cases = ["a\n\nb", "", "a\n\n\n\nb", "a\n\n", "\n\nx", "one"]
    sentence_cases = ["a\n\nb\n", "\n\n", " x \n\ty\n", "one", "a\n \n"]
    ngram_cases = [(["a", "b", "c"], 2), (["a"], 2), ([], 0), (["a", "b"], 3), (["x"], 1)]
    top_bottom_cases = [([0, 1, 9, 10], 11), ([0, 1, 3, 9, 10], 11), ([0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10], 11),
                        ([9, 10], 11), ([0], 11), ([], 11), ([5], 11), ([0, 1, 2], 3)]
    remove_punct_cases = ["Hello, World!", "中文。Ｔｅｓｔ", "don't", "", "!\"#$%&'()*+,-./:;<=>?@[\\]^_`{|}~"]
    get_words_cases = ["Hello World", "  spaced  out ", "", "a", "中 文", "Don't!", "ΟΣ",
                       "tab\tseparated words", "s p a c e d"]

    # One batch per fn: the harness writes all records of a batch with the last record's
    # columns, so different output shapes must not be mixed.
    paragraph_records = run_cpp([{"op": "text-utils", "fn": "paragraphs", "text": text}
                                 for text in paragraph_cases])
    sentence_records = run_cpp([{"op": "text-utils", "fn": "sentences", "text": text}
                                for text in sentence_cases])
    ngram_records = run_cpp([{"op": "text-utils", "fn": "ngrams", "items": items, "n": n}
                             for items, n in ngram_cases])
    top_bottom_records = run_cpp([{"op": "text-utils", "fn": "top-bottom", "indices": indices,
                                   "num_paragraphs": num} for indices, num in top_bottom_cases])
    remove_punct_records = run_cpp([{"op": "text-utils", "fn": "remove-punct", "text": text}
                                    for text in remove_punct_cases])
    get_words_records = run_cpp([{"op": "text-utils", "fn": "get-words", "text": text}
                                 for text in get_words_cases])

    for record, text in zip(paragraph_records, paragraph_cases):
        assert record["items"] == text_utils_ns["get_paragraphs"](text), (text, record)
    for record, text in zip(sentence_records, sentence_cases):
        assert record["items"] == text_utils_ns["get_sentences"](text), (text, record)
    for record, (items, n) in zip(ngram_records, ngram_cases):
        expected = [list(g) for g in text_utils_ns["get_ngrams"](items, n)]
        assert record["ngrams"] == expected, (items, n, record)
    for record, (indices, num) in zip(top_bottom_records, top_bottom_cases):
        expected = text_utils_ns["is_paragraph_indices_in_top_or_bottom_only"](indices, num)
        assert record["result"] == expected, (indices, num, record)
    for record, text in zip(remove_punct_records, remove_punct_cases):
        assert record["text"] == text_utils_ns["remove_punctuation"](text), (text, record)
    for record, text in zip(get_words_records, get_words_cases):
        expected_words, expected_positions = text_utils_ns["get_words"](text)
        assert record["words"] == expected_words, (text, record)
        assert record["positions"] == expected_positions, (text, record)

    # ---- utils/constants.py ----
    import regex

    constants_ns = {"re": re, "regex": regex, "__name__": "curator_constants"}
    exec(compile(ast.parse((package / "stages/text/utils/constants.py").read_text()),
                 str(package / "stages/text/utils/constants.py"), "exec"), constants_ns)

    (constants_data,) = run_cpp([{"op": "constants", "fn": "data"}])
    assert constants_data["end_marks"] == list(constants_ns["end_marks"])
    # Upstream ellipsis_marks is a set: order is hash-seed dependent, compare as sets.
    assert sorted(constants_data["ellipsis_marks"]) == sorted(constants_ns["ellipsis_marks"])
    assert constants_data["policy_substrings"] == list(constants_ns["policy_substrings"])
    assert constants_data["white_space_list"] == list(constants_ns["white_space_list"])
    assert sorted(constants_data["common_english_words"]) == \
        sorted(constants_ns["common_english_words"])
    assert sorted(constants_data["bullet_list"]) == sorted(constants_ns["bullet_list"])

    count_cases = [
        ("alpha-count", "abc123中文。É🙂"), ("digit-count", "abc123٣3"),
        ("alphanum-count", "aZ09\n?!,.中"), ("paren-count", "([x])⟨⟩{}🙂"),
        ("hash-runs", "###a##"), ("alpha-search", "123"), ("alpha-search", "123é"),
        ("digit-search", "abc"), ("digit-search", "abc5"),
    ]
    count_records = run_cpp([{"op": "constants", "fn": fn, "text": text}
                             for fn, text in count_cases if not fn.endswith("search")])
    search_records = run_cpp([{"op": "constants", "fn": fn, "text": text}
                              for fn, text in count_cases if fn.endswith("search")])
    for (fn, text), record in zip([c for c in count_cases if not c[0].endswith("search")],
                                  count_records):
        if fn == "alpha-count":
            expected = len(constants_ns["regex_alpha"].findall(text))
        elif fn == "digit-count":
            expected = len(constants_ns["regex_digit"].findall(text))
        elif fn == "alphanum-count":
            expected = len(constants_ns["regex_alphanum"].findall(text))
        elif fn == "paren-count":
            expected = len(constants_ns["regex_paren"].findall(text))
        else:
            expected = len(constants_ns["regex_hash"].findall(text))
        assert record["count"] == expected, (fn, text, record)
    for (fn, text), record in zip([c for c in count_cases if c[0].endswith("search")],
                                  search_records):
        if fn == "alpha-search":
            expected = bool(constants_ns["regex_alpha"].search(text))
        else:
            expected = bool(constants_ns["regex_digit"].search(text))
        assert record["found"] == expected, (fn, text, record)

    url_texts = [
        "see https://a.com/x?y=1 and http://b.org/p%20q end",
        "no urls here",
        "trailing percent https://c.io/ab% breaks",
        "ftp://not-matched.dev http://ok.co",
    ]
    url_records = run_cpp([{"op": "constants", "fn": "url-findall", "text": text}
                           for text in url_texts])
    for text, record in zip(url_texts, url_records):
        expected = constants_ns["regex_url"].findall(text)
        assert record["matches"] == expected, (text, record, expected)
        assert record["count"] == len(expected)


def compare_stages_text_io():
    """Differential parity for stages/text/io/writer/utils.py batched()."""
    package = root.parents[1]

    def run_cpp(rows):
        result = subprocess.run([sys.argv[2], "pipeline"], input=encode(rows),
                                capture_output=True, text=True, encoding="utf-8")
        assert result.returncode == 0, result.stderr
        return records(result.stdout)

    tree = ast.parse((package / "stages/text/io/writer/utils.py").read_text())
    node = next(n for n in tree.body
                if isinstance(n, ast.FunctionDef) and n.name == "batched")
    namespace = {}
    module = ast.Module(body=[node], type_ignores=[])
    ast.fix_missing_locations(module)
    exec(compile(module, "writer/utils.py", "exec"), namespace)
    exec("from itertools import islice", namespace)
    batched = namespace["batched"]

    cases = [
        {"values": [], "n": 3},
        {"values": ["a"], "n": 3},
        {"values": ["a", "b", "c", "d", "e", "f"], "n": 3},
        {"values": ["a", "b", "c", "d", "e", "f", "g"], "n": 3},
        {"values": ["a", "b", "c", "d"], "n": 1},
        {"values": ["a", "b", "c", "d"], "n": 10},
        {"values": ["x", "y"], "n": 2},
        # Python bool is an int subclass: True/False behave as 1/0.
        {"values": ["a", "b", "c"], "n": True, "cpp_n": 1},
    ]
    records_out = run_cpp([{"op": "batched", "values": case["values"],
                            "n": case.get("cpp_n", case["n"])} for case in cases])
    for case, record in zip(cases, records_out):
        expected = [list(batch) for batch in batched(case["values"], case["n"])]
        assert record["batches"] == expected, (case, record)

    errors = run_cpp([{"op": "batched", "values": ["a"], "n": n} for n in (0, -2)])
    for record in errors:
        try:
            list(batched(["a"], 0))
        except ValueError as error:
            assert record["error"] == str(error), record
        else:
            raise AssertionError("n < 1 must fail")


def compare_stages_remaining():
    """Differential parity for the remaining portable stages ports: math/download/mime_types.py,
    interleaved/utils/constants.py, synthetic/nemotron_cc/prompts.py,
    synthetic/omni/utils/conversation.py, interleaved/utils/validation_utils.py,
    interleaved/filter/image_to_text_ratio_filter.py and math/modifiers/merge_chunks.py."""
    package = root.parents[1]

    def run_cpp(rows):
        result = subprocess.run([sys.argv[2], "pipeline"], input=encode(rows),
                                capture_output=True, text=True, encoding="utf-8")
        assert result.returncode == 0, result.stderr
        return records(result.stdout)

    def load_nodes(path, names, extra):
        tree = ast.parse(Path(path).read_text())
        wanted = []
        for node in tree.body:
            if isinstance(node, (ast.FunctionDef, ast.ClassDef)) and node.name in names:
                wanted.append(node)
            elif (isinstance(node, ast.Assign) and len(node.targets) == 1
                  and isinstance(node.targets[0], ast.Name) and node.targets[0].id in names):
                wanted.append(node)
            elif (isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name)
                  and node.target.id in names):
                wanted.append(node)
        namespace = dict(extra)
        module = ast.Module(body=wanted, type_ignores=[])
        ast.fix_missing_locations(module)
        exec(compile(module, str(path), "exec"), namespace)
        return namespace

    def df_to_records(df):
        out = []
        for record in df.to_dict("records"):
            row = {}
            for key, value in record.items():
                if value is None or (isinstance(value, float) and math.isnan(value)):
                    row[key] = None
                else:
                    row[key] = value
            out.append(row)
        return out

    def make_batch(columns, rows):
        data = []
        for row in rows:
            entry = dict(row)
            for column in columns:
                entry.setdefault(column, None)
            data.append(entry)
        return DocumentBatch("test", pd.DataFrame(data))

    # ---- math/download/mime_types.py ----
    namespace = {}
    exec(compile(ast.parse((package / "stages/math/download/mime_types.py").read_text()),
                 "mime_types.py", "exec"), namespace)
    (mime_record,) = run_cpp([{"op": "mime-sets"}])
    for key, upstream_name in [("text_mime", "TEXT_MIME_TYPES"), ("html_mime", "HTML_MIME_TYPES"),
                               ("text_magic", "TEXT_MAGIC_TYPES"), ("html_magic", "HTML_MAGIC_TYPES")]:
        assert mime_record[key] == sorted(namespace[upstream_name]), (key, mime_record)

    # ---- interleaved/utils/constants.py ----
    namespace = {}
    exec(compile(ast.parse((package / "stages/interleaved/utils/constants.py").read_text()),
                 "constants.py", "exec"), namespace)
    (constants_record,) = run_cpp([{"op": "interleaved-constants"}])
    for key, upstream_name in [("webdataset", "DEFAULT_WEBDATASET_EXTENSIONS"),
                               ("json", "DEFAULT_JSON_EXTENSIONS"),
                               ("image", "DEFAULT_IMAGE_EXTENSIONS")]:
        assert constants_record[key] == list(namespace[upstream_name]), (key, constants_record)

    # ---- synthetic/nemotron_cc/prompts.py ----
    namespace = {}
    exec(compile(ast.parse((package / "stages/synthetic/nemotron_cc/prompts.py").read_text()),
                 "prompts.py", "exec"), namespace)
    (prompts_record,) = run_cpp([{"op": "nemotron-prompts"}])
    for key, upstream_name in [("system", "NEMOTRON_CC_SYSTEM_PROMPT"),
                               ("distill_system", "NEMOTRON_CC_DISTILL_SYSTEM_PROMPT"),
                               ("wikipedia", "WIKIPEDIA_REPHRASING_PROMPT_TEMPLATE"),
                               ("diverse_qa", "DIVERSE_QA_PROMPT_TEMPLATE"),
                               ("distill", "DISTILL_PROMPT_TEMPLATE"),
                               ("extract_knowledge", "EXTRACT_KNOWLEDGE_PROMPT_TEMPLATE"),
                               ("knowledge_list", "KNOWLEDGE_LIST_PROMPT_TEMPLATE")]:
        assert prompts_record[key] == namespace[upstream_name], (key, prompts_record)

    # ---- synthetic/omni/utils/conversation.py ----
    # Postponed annotations + ClassVar require the exec'd module to be resolvable via
    # sys.modules so dataclasses can resolve its type hints.
    holder = SimpleNamespace()
    namespace = holder.__dict__
    namespace["__name__"] = "conversation_parity"
    sys.modules["conversation_parity"] = holder
    exec(compile(ast.parse((package / "stages/synthetic/omni/utils/conversation.py").read_text()),
                 "conversation.py", "exec"), namespace)
    ConversationSample = namespace["ConversationSample"]

    def expected_conversation(text):
        sample = json.loads(text)
        try:
            return ("ok", ConversationSample.from_dict(sample).to_dict())
        except (TypeError, ValueError) as error:
            return ("error", str(error))

    good_samples = [
        json.dumps({"conversation": [
            {"sender": "user", "fragments": ["你好 ", {"t": "image", "value": "a.png"},
                                             {"type": "audio", "value": "a.wav"}]},
            {"sender": "assistant", "fragments": [
                {"t": "video", "value": "b.mp4", "start_time": 1.5, "end_time": None}, "done"]},
        ]}, ensure_ascii=True),
        json.dumps({"conversation": None}),
        json.dumps({"conversation": []}),
        "{}",
        json.dumps({"other": 1}),
        # falsy "t" falls back to the "type" alias upstream (`frag.get("t") or frag.get("type")`)
        json.dumps({"conversation": [{"fragments": [{"t": "", "type": "audio", "value": "a.wav"}]}]}),
    ]
    got = run_cpp([{"op": "conversation-roundtrip", "sample": text} for text in good_samples])
    for text, record in zip(good_samples, got):
        status, expected = expected_conversation(text)
        assert status == "ok", (text, expected)
        assert record["dict"] == expected, (text, record)

    bad_samples = [
        json.dumps({"conversation": "text"}),
        json.dumps({"conversation": [5]}),
        json.dumps({"conversation": [{"sender": "user", "fragments": "x"}]}),
        json.dumps({"conversation": [{"fragments": [5]}]}),
        json.dumps({"conversation": [{"fragments": [{"t": 5, "value": "a.png"}]}]}),
        json.dumps({"conversation": [{"fragments": [{"value": "a.png"}]}]}),
        json.dumps({"conversation": [{"fragments": [{"t": "pdf", "value": "a"}]}]}),
        json.dumps({"conversation": [{"fragments": [{"t": "image", "value": "a", "extra": 1}]}]}),
        json.dumps({"conversation": [{"fragments": [{"t": "video"}]}]}),
        # Multiple unknown kwargs: upstream reports the insertion-order first key,
        # not the sorted-map first.
        json.dumps({"conversation": [
            {"fragments": [{"t": "image", "value": "a", "zzz": 1, "aaa": 2}]}]}),
    ]
    got = run_cpp([{"op": "conversation-roundtrip", "sample": text} for text in bad_samples])
    for text, record in zip(bad_samples, got):
        status, expected = expected_conversation(text)
        assert status == "error", (text, record)
        assert record["error"] == expected, (text, record)

    # ---- interleaved/utils/validation_utils.py ----
    sys.modules.setdefault("loguru", SimpleNamespace(logger=logger))
    namespace = {}
    exec(compile(ast.parse((package / "stages/interleaved/utils/validation_utils.py").read_text()),
                 "validation_utils.py", "exec"), namespace)
    validate = namespace["validate_and_project_source_fields"]
    resolve = namespace["resolve_storage_options"]

    def expected_projection(sample, fields, excluded):
        try:
            return ("ok", validate(sample, fields, excluded))
        except ValueError as error:
            return ("error", str(error))

    sample = {"a": 1, "b": {"x": "中文", "y": [1, {"z": "é"}]}, "c": [1, "two"],
              "d": None, "e": "plain", "secret": "hide"}
    cases = [
        (sample, None, set()),
        (sample, ["a", "missing", "b"], {"secret"}),
        (sample, None, {"secret", "b"}),
        ({}, None, set()),
        ({"nested": {"deep": {"list": [True, None, 3.5]}}}, None, set()),
    ]
    got = run_cpp([{"op": "validate-source-fields", "sample": json.dumps(sample, ensure_ascii=True),
                    "fields": fields if fields is not None else None,
                    "excluded": sorted(excluded)}
                   for sample, fields, excluded in cases])
    for (sample, fields, excluded), record in zip(cases, got):
        status, expected = expected_projection(sample, fields, excluded)
        assert status == "ok", (sample, expected)
        assert record["projected"] == expected, (sample, record)

    reserved_cases = [
        (sample, ["a", "secret"], {"secret"}),
        (sample, ["secret", "a", "b"], {"secret", "b"}),
    ]
    got = run_cpp([{"op": "validate-source-fields", "sample": json.dumps(sample, ensure_ascii=True),
                    "fields": fields, "excluded": sorted(excluded)}
                   for sample, fields, excluded in reserved_cases])
    for (sample, fields, excluded), record in zip(reserved_cases, got):
        status, expected = expected_projection(sample, fields, excluded)
        assert status == "error", (sample, record)
        assert record["error"] == expected, (sample, record)

    class TaskShim:
        def __init__(self, metadata):
            self._metadata = metadata

    option_cases = [
        ({"source_storage_options": {"k": "v"}}, None),
        ({"source_storage_options": {}}, {"storage_options": {"a": 1}}),
        ({"source_storage_options": "str"}, {"storage_options": {"a": 1}}),
        (None, None),
        (None, {"storage_options": {"b": [1, 2]}}),
    ]
    got = run_cpp([{"op": "resolve-storage-options",
                    "task_metadata": json.dumps(task) if task is not None else None,
                    "io_kwargs": json.dumps(kwargs) if kwargs is not None else None}
                   for task, kwargs in option_cases])
    for (task, kwargs), record in zip(option_cases, got):
        expected = resolve(TaskShim(task) if task is not None else None, kwargs)
        assert record["options"] == expected, (task, kwargs, record)

    # ---- interleaved/filter/image_to_text_ratio_filter.py ----
    ratio_ns = load_nodes(
        package / "stages/interleaved/filter/image_to_text_ratio_filter.py",
        ["InterleavedImageToTextRatioFilterStage", "_text_word_count",
         "DEFAULT_IMAGE_TO_TEXT_MIN_RATIO", "DEFAULT_IMAGE_TO_TEXT_MAX_RATIO"],
        {"dataclass": dataclass, "pd": pd, "BaseInterleavedFilterStage": object})
    RatioStage = ratio_ns["InterleavedImageToTextRatioFilterStage"]

    ratio_cases = [
        # (rows, min_ratio, max_ratio or None)
        ([{"sample_id": "a", "modality": "image", "text_content": None},
          {"sample_id": "a", "modality": "image", "text_content": None},
          {"sample_id": "a", "modality": "text", "text_content": "one two three four five"},
          {"sample_id": "b", "modality": "image", "text_content": None},
          {"sample_id": "b", "modality": "text", "text_content": ""},
          {"sample_id": "c", "modality": "text", "text_content": "word"},
          {"sample_id": None, "modality": "image", "text_content": None}], 0.1, 0.5),
        ([{"sample_id": "a", "modality": "image"}, {"sample_id": "a", "modality": "text"}], 0.0, None),
        ([{"sample_id": "a", "modality": "text", "text_content": 5},
          {"sample_id": "a", "modality": "image", "text_content": None},
          {"sample_id": "b", "modality": "text", "text_content": "中　文 x"},
          {"sample_id": "b", "modality": "image", "text_content": None}], 0.5, 2.0),
        ([{"modality": "image", "text_content": None}, {"modality": "text", "text_content": "a b"}], 5.0, 6.0),
        ([{"sample_id": "a", "modality": "image", "text_content": None},
          {"sample_id": "a", "modality": "text", "text_content": None}], 0.0, 0.0),
        # numerically equal sample ids (5 and 5.0) are one pandas group
        ([{"sample_id": 5, "modality": "image", "text_content": None},
          {"sample_id": 5.0, "modality": "text", "text_content": "one two three four"}],
         0.1, 0.5),
    ]
    ratio_rows = []
    for rows, min_ratio, max_ratio in ratio_cases:
        frame = pd.DataFrame([dict(row) for row in rows])
        ratio_rows.append({"op": "image-text-ratio", "rows": rows,
                           "columns": list(frame.columns), "min": min_ratio, "max": max_ratio})
    got = run_cpp(ratio_rows)
    for (rows, min_ratio, max_ratio), record in zip(ratio_cases, got):
        frame = pd.DataFrame([dict(row) for row in rows])
        stage = RatioStage(min_ratio=min_ratio,
                           max_ratio=float("inf") if max_ratio is None else max_ratio)
        expected = [bool(v) for v in stage.content_keep_mask(None, frame)]
        assert record["keep"] == expected, (rows, record)

    # the per-group group["modality"] access raises KeyError when the column is absent
    (record,) = run_cpp([{"op": "image-text-ratio",
                          "rows": [{"sample_id": "a", "text_content": None}],
                          "columns": ["sample_id", "text_content"],
                          "min": 0.1, "max": 0.5}])
    assert record["error"] == "'modality'", record

    # ---- math/modifiers/merge_chunks.py ----
    merge_ns = load_nodes(
        package / "stages/math/modifiers/merge_chunks.py", ["ChunkMergeStage"],
        {"pd": pd, "logger": logger, "ProcessingStage": ProcessingStage,
         "DocumentBatch": DocumentBatch, "NodeInfo": object, "WorkerMetadata": object})
    ChunkMerge = merge_ns["ChunkMergeStage"]

    merge_cases = [
        # defaults exercise: dedup, marker/null/empty filters, sort, concat, sum, first
        {"kwargs": {}, "columns": ["cleaned_text", "url", "chunk_id", "num_generated_tokens",
                                   "num_input_tokens", "meta"],
         "rows": [
             {"cleaned_text": "c chunk", "url": "u2", "chunk_id": 1, "num_generated_tokens": 5,
              "num_input_tokens": 2, "meta": "m2"},
             {"cleaned_text": "b first", "url": "u1", "chunk_id": 0, "num_generated_tokens": 10,
              "num_input_tokens": 3, "meta": "m1"},
             {"cleaned_text": "b dup", "url": "u1", "chunk_id": 0, "num_generated_tokens": 99,
              "num_input_tokens": 99, "meta": "mX"},
             {"cleaned_text": "b second", "url": "u1", "chunk_id": 1, "num_generated_tokens": None,
              "num_input_tokens": 1, "meta": "m1b"},
             {"cleaned_text": "NO USEFUL CONTENT", "url": "u3", "chunk_id": 0,
              "num_generated_tokens": 1, "num_input_tokens": 1, "meta": "m3"},
             {"cleaned_text": None, "url": "u4", "chunk_id": 0, "num_generated_tokens": 1,
              "num_input_tokens": 1, "meta": "m4"},
             {"cleaned_text": "", "url": "u5", "chunk_id": 0, "num_generated_tokens": 1,
              "num_input_tokens": 1, "meta": "m5"},
             {"cleaned_text": "\n", "url": "u6", "chunk_id": 0, "num_generated_tokens": 1,
              "num_input_tokens": 1, "meta": "m6"},
             {"cleaned_text": '"NO USEFUL CONTENT"', "url": "u7", "chunk_id": 0,
              "num_generated_tokens": 1, "num_input_tokens": 1, "meta": "m7"},
         ]},
        # custom groupby/short max_text_length/empty-after-filter
        {"kwargs": {"groupby_columns": ["doc"], "max_text_length": 5, "separator": "|"},
         "columns": ["cleaned_text", "doc", "chunk_id"],
         "rows": [
             {"cleaned_text": "long chunk one", "doc": "d1", "chunk_id": 1},
             {"cleaned_text": "abc", "doc": "d1", "chunk_id": 0},
             {"cleaned_text": "NO USEFUL CONTENT", "doc": "d2", "chunk_id": 0},
         ]},
        # raw text concat and float sum via null
        {"kwargs": {}, "columns": ["cleaned_text", "text", "url", "chunk_id"],
         "rows": [
             {"cleaned_text": "x", "text": 1.5, "url": "u1", "chunk_id": 0},
             {"cleaned_text": "y", "text": None, "url": "u1", "chunk_id": 1},
         ]},
        # all filtered out
        {"kwargs": {}, "columns": ["cleaned_text", "url", "chunk_id"],
         "rows": [{"cleaned_text": "NO USEFUL CONTENT", "url": "u1", "chunk_id": 0}]},
        # empty input
        {"kwargs": {}, "columns": ["cleaned_text", "url"], "rows": []},
        # pandas groupby dropna: a null groupby key row is dropped entirely
        {"kwargs": {}, "columns": ["cleaned_text", "url", "chunk_id"],
         "rows": [{"cleaned_text": "keep", "url": None, "chunk_id": 0},
                  {"cleaned_text": "a", "url": "u1", "chunk_id": 0},
                  {"cleaned_text": "b", "url": "u1", "chunk_id": 1}]},
        # a null in a FILTERED row still types the whole column: int sums render
        # as float64 ("15.0") because dtype is fixed before any filtering
        {"kwargs": {}, "columns": ["cleaned_text", "url", "chunk_id", "num_generated_tokens"],
         "rows": [
             {"cleaned_text": "a", "url": "u1", "chunk_id": 0, "num_generated_tokens": 5},
             {"cleaned_text": "b", "url": "u1", "chunk_id": 1, "num_generated_tokens": 10},
             {"cleaned_text": "NO USEFUL CONTENT", "url": "u9", "chunk_id": 0,
              "num_generated_tokens": None}]},
        # bool sum columns count the True values
        {"kwargs": {"sum_columns": ["flag"]},
         "columns": ["cleaned_text", "url", "chunk_id", "flag"],
         "rows": [
             {"cleaned_text": "a", "url": "u1", "chunk_id": 0, "flag": True},
             {"cleaned_text": "b", "url": "u1", "chunk_id": 1, "flag": False}]},
        # object sum columns concatenate strings; a null-only group sums to 0
        {"kwargs": {"sum_columns": ["tag"]},
         "columns": ["cleaned_text", "url", "chunk_id", "tag"],
         "rows": [
             {"cleaned_text": "a", "url": "u1", "chunk_id": 0, "tag": "x"},
             {"cleaned_text": "b", "url": "u1", "chunk_id": 1, "tag": "y"},
             {"cleaned_text": "c", "url": "u2", "chunk_id": 0, "tag": None}]},
        # numerically equal keys (5 and 5.0) group together; the float64 key
        # column renders the key via repr
        {"kwargs": {}, "columns": ["cleaned_text", "url", "chunk_id"],
         "rows": [
             {"cleaned_text": "a", "url": 5, "chunk_id": 0},
             {"cleaned_text": "b", "url": 5.0, "chunk_id": 1}]},
    ]
    merge_requests = []
    for case in merge_cases:
        kwargs = dict(case["kwargs"])
        merge_requests.append({
            "op": "chunk-merge",
            "text_field": kwargs.get("text_field", "cleaned_text"),
            "has_raw_text_field": "raw_text_field" in kwargs or kwargs.get("raw_text_field", "text") is not None,
            "raw_text_field": kwargs.get("raw_text_field", "text"),
            "chunk_id_field": kwargs.get("chunk_id_field", "chunk_id"),
            "groupby": kwargs.get("groupby_columns"),
            "markers": kwargs.get("no_content_markers"),
            "sums": kwargs.get("sum_columns"),
            "max_text_length": kwargs.get("max_text_length", 900000),
            "separator": kwargs.get("separator", "\n"),
            "columns": case["columns"],
            "rows": case["rows"],
        })
    got = run_cpp(merge_requests)
    for case, record in zip(merge_cases, got):
        kwargs = dict(case["kwargs"])
        stage = ChunkMerge(**kwargs) if kwargs else ChunkMerge()
        result = stage.process(make_batch(case["columns"], case["rows"]))
        assert record["rows"] == df_to_records(result.data), (case, record)

    # Modern pandas multi-column sort_values orders mixed-type keys without raising
    # (numbers first); covered by running the upstream stage on such a batch below.
    mixed_sort_case = {"kwargs": {}, "columns": ["cleaned_text", "url", "chunk_id"],
                       "rows": [{"cleaned_text": "a", "url": "u1", "chunk_id": 1},
                                {"cleaned_text": "b", "url": "u1", "chunk_id": "x"},
                                {"cleaned_text": "c", "url": 2, "chunk_id": 0}]}
    got = run_cpp([{"op": "chunk-merge", "text_field": "cleaned_text",
                    "has_raw_text_field": True, "raw_text_field": "text",
                    "chunk_id_field": "chunk_id", "groupby": None, "markers": None,
                    "sums": None, "max_text_length": 900000, "separator": "\n",
                    "columns": mixed_sort_case["columns"],
                    "rows": mixed_sort_case["rows"]}])
    (record,) = got
    result = ChunkMerge().process(make_batch(mixed_sort_case["columns"],
                                             mixed_sort_case["rows"]))
    assert record["rows"] == df_to_records(result.data), (mixed_sort_case, record)

    # missing columns raise pandas KeyError on first touch (text, groupby keys,
    # then chunk_id)
    (record,) = run_cpp([{"op": "chunk-merge", "text_field": "cleaned_text",
                          "has_raw_text_field": True, "raw_text_field": "text",
                          "chunk_id_field": "chunk_id", "groupby": None, "markers": None,
                          "sums": None, "max_text_length": 900000, "separator": "\n",
                          "columns": ["cleaned_text", "url"],
                          "rows": [{"cleaned_text": "a", "url": "u1"}]}])
    assert record["error"] == "'chunk_id'", record


def compare_final_misc():
    """Final sweep parity: utils/prompts.py, core/constants.py, core/serve/constants.py,
    metrics/constants.py, stages/deduplication/fuzzy/utils.py, stages/text/models/utils.py
    (format_name_with_suffix), utils/column_utils.py (resolve_filename_column),
    tasks/{file_group,lance,ocr}.py, utils/decoder_utils.py (find_closest_indices) and
    utils/writer_utils.py (JsonEncoderCustom UUID branch)."""
    import dataclasses

    package = root.parents[1]

    def run_cpp(rows):
        result = subprocess.run([sys.argv[2], "pipeline"], input=encode(rows),
                                capture_output=True, text=True, encoding="utf-8")
        assert result.returncode == 0, result.stderr
        return records(result.stdout)

    def load_nodes(path, names, extra):
        tree = ast.parse(Path(path).read_text())
        wanted = []
        for node in tree.body:
            if isinstance(node, (ast.FunctionDef, ast.ClassDef)) and node.name in names:
                wanted.append(node)
            elif (isinstance(node, ast.Assign) and len(node.targets) == 1
                  and isinstance(node.targets[0], ast.Name) and node.targets[0].id in names):
                wanted.append(node)
            elif (isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name)
                  and node.target.id in names):
                wanted.append(node)
        namespace = dict(extra)
        module = ast.Module(body=wanted, type_ignores=[])
        ast.fix_missing_locations(module)
        exec(compile(module, str(path), "exec"), namespace)
        return namespace

    # ---- utils/prompts.py ----
    namespace = {}
    exec(compile(ast.parse((package / "utils/prompts.py").read_text()),
                 "prompts.py", "exec"), namespace)
    (record,) = run_cpp([{"op": "prompts-constants"}])
    for key, upstream_name in [("html_to_text_prompt", "HTML_TO_TEXT_PROMPT"),
                               ("html_to_text_prompt_code", "HTML_TO_TEXT_PROMPT_CODE"),
                               ("math_topic_classification_prompt", "MATH_TOPIC_CLASSIFICATION_PROMPT"),
                               ("code_quality_prompt_simplified", "CODE_QUALITY_PROMPT_SIMPLIFIED"),
                               ("code_quality_prompt", "CODE_QUALITY_PROMPT"),
                               ("mind_two_profs", "mind_two_profs"),
                               ("mind_teacher_student", "mind_teacher_student"),
                               ("mind_two_students", "mind_two_students"),
                               ("mind_interview", "mind_interview"),
                               ("mind_problem_solving", "mind_problem_solving"),
                               ("mind_layman_knowall", "mind_layman_knowall"),
                               ("mind_debate", "mind_debate")]:
        assert record[key] == namespace[upstream_name], (key, record)

    # ---- core/constants.py, core/serve/constants.py, metrics/constants.py,
    #      stages/deduplication/fuzzy/utils.py, stages/text/models/utils.py fields ----
    def module_consts(path):
        namespace = {}
        exec(compile(ast.parse(Path(path).read_text()), str(path), "exec"), namespace)
        return namespace

    core_ns = module_consts(package / "core/constants.py")
    serve_ns = module_consts(package / "core/serve/constants.py")
    metrics_ns = module_consts(package / "metrics/constants.py")
    fuzzy_ns = module_consts(package / "stages/deduplication/fuzzy/utils.py")
    text_models_ns = load_nodes(package / "stages/text/models/utils.py",
                                ["INPUT_ID_FIELD", "ATTENTION_MASK_FIELD", "SEQ_ORDER_FIELD",
                                 "TOKEN_LENGTH_FIELD"], {})
    uid = os.getuid()
    (record,) = run_cpp([{"op": "core-constants", "uid": uid}])
    pairs = ([("core_" + name.lower(), value) for name, value in core_ns.items()
              if name.isupper()] +
             [("serve_" + name.lower(), value) for name, value in serve_ns.items()
              if name.isupper()
              and name not in ("DEFAULT_SERVE_PORT", "DEFAULT_SERVE_HEALTH_TIMEOUT_S")] +
             [("metrics_" + name.lower(), metrics_ns[name]) for name in
              ["GRAFANA_VERSION", "PROMETHEUS_YAML_TEMPLATE", "PROMETHEUS_PORT_FILE",
               "PROMETHEUS_PID_FILE", "GRAFANA_PORT_FILE", "GRAFANA_PID_FILE",
               "GRAFANA_INI_TEMPLATE", "GRAFANA_DASHBOARD_YAML_TEMPLATE",
               "GRAFANA_DATASOURCE_YAML_TEMPLATE", "DEFAULT_PROMETHEUS_WEB_PORT",
               "DEFAULT_GRAFANA_WEB_PORT"]] +
             [("fuzzy_" + key, fuzzy_ns[name]) for name, key in
              [("CURATOR_DEFAULT_MINHASH_FIELD", "minhash_field"),
               ("CURATOR_LSH_BUCKET_FIELD", "bucket_field"),
               ("CURATOR_FUZZY_DUPLICATE_GROUP_FIELD", "group_field")]] +
             [("text_model_" + name.lower(), text_models_ns[name]) for name in
              ["INPUT_ID_FIELD", "ATTENTION_MASK_FIELD", "SEQ_ORDER_FIELD", "TOKEN_LENGTH_FIELD"]])
    for key, expected in pairs:
        assert key in record, (key, record)
        assert record[key] == expected, (key, record)
    assert record["core_default_serve_port"] == core_ns["DEFAULT_SERVE_PORT"]
    assert record["core_default_serve_health_timeout_s"] == \
        core_ns["DEFAULT_SERVE_HEALTH_TIMEOUT_S"]
    assert record["metrics_default_path"] == \
        f"/tmp/nemo_curator_metrics_{uid}", record["metrics_default_path"]

    # ---- stages/text/models/utils.py format_name_with_suffix ----
    fmt_ns = load_nodes(package / "stages/text/models/utils.py",
                        ["format_name_with_suffix"], {})
    format_name = fmt_ns["format_name_with_suffix"]
    name_cases = [
        ("nvidia/llama-3.1-8B-Instruct", "_classifier"),
        ("Qwen/Qwen3-32B", "_token_splitter"),
        ("phi-4", "_llm_cleanup"),
        ("org/Weird-Name_MIX", ""),
        ("A/B-C-D/e.f-g", "_x"),
    ]
    got = run_cpp([{"op": "format-name-suffix", "model_identifier": m, "suffix": s}
                   for m, s in name_cases])
    for (model, suffix), record in zip(name_cases, got):
        assert record["name"] == format_name(model, suffix=suffix), (model, record)

    # ---- utils/column_utils.py resolve_filename_column ----
    col_ns = load_nodes(package / "utils/column_utils.py", ["resolve_filename_column"], {})
    resolve_column = col_ns["resolve_filename_column"]

    def expected_column(value):
        try:
            result = resolve_column(value)
            # the C++ op renders "no column" ("" or None) as JSON null
            return ("ok", None if result in (None, "") else result)
        except ValueError as error:
            return ("error", str(error))

    column_cases = [(True, "True"), (False, "False"), ("custom_name", "custom_name"),
                    ("", "''"), ("file_name", "file_name")]
    got = run_cpp([{"op": "resolve-filename-column", "value": value,
                    "invalid_repr": repr_py} for value, repr_py in column_cases])
    for (value, repr_py), record in zip(column_cases, got):
        status, expected = expected_column(value)
        assert status == "ok", (value, record)
        assert record["column"] == expected, (value, record)
    column_errors = [(None, "None"), (5, "5"), (["a"], "['a']")]
    got = run_cpp([{"op": "resolve-filename-column", "value": value,
                    "invalid_repr": repr_py} for value, repr_py in column_errors])
    for (value, repr_py), record in zip(column_errors, got):
        status, expected = expected_column(value)
        assert status == "error", (value, record)
        assert record["error"] == expected, (value, record)

    # ---- tasks/file_group.py + tasks/lance.py deterministic ids ----
    hash_ns = module_consts(package / "utils/hash_utils.py")
    upstream_hash = hash_ns["get_deterministic_hash"]
    file_group_cases = [
        ["b.txt", "a.txt", "c.txt"],
        [],
        ["only.txt"],
        ["x.tar.gz", "y.tar.gz", "x.tar.gz"],
    ]
    got = run_cpp([{"op": "file-group-id", "paths": paths} for paths in file_group_cases])
    for paths, record in zip(file_group_cases, got):
        assert record["id"] == upstream_hash(sorted(paths)), (paths, record)

    # ---- fragments.h fragment_to_py_str (pandas .astype(str)) ----
    # Multi-key objects must render in JSON insertion order (CPython dict repr), not
    # sorted key order; nested containers exercise the recursive repr path.
    py_str_cases = [
        {"b": 1, "a": 2},
        {"z": {"y": 1, "x": 2}, "a": [True, None, "s"]},
        [{"y": 1, "x": 2}, 3, {"k": "v"}],
        {"only": 1},
        7, 1.5, "text", True, None,
        [1, [2, {"b": 1, "a": 2}]],
    ]
    got = run_cpp([{"op": "fragment-py-str", "value": value} for value in py_str_cases])
    for value, record in zip(py_str_cases, got):
        assert record["str"] == str(value), (value, record)

    lance_cases = [
        ("s3://bucket/ds.lance", 3, [7, 1, 9]),
        ("ds.lance", 0, []),
        ("/local/path.lance", 12, [0]),
    ]
    got = run_cpp([{"op": "lance-task-id", "path": path, "version": version,
                    "fragment_ids": ids} for path, version, ids in lance_cases])
    for (path, version, ids), record in zip(lance_cases, got):
        parts = [path, str(version), *(str(i) for i in ids)]
        assert record["id"] == upstream_hash(parts), (path, record)

    # ---- tasks/ocr.py OCRDenseItem ----
    ocr_ns = load_nodes(package / "tasks/ocr.py", ["OCRDenseItem"],
                        {"dataclass": dataclass, "Iterable": Iterable, "Any": Any})
    OCRDenseItem = ocr_ns["OCRDenseItem"]

    def as_plain_dict(item):
        # tuples (join emits a tuple bbox) normalize to lists through JSON
        if item is None:
            return None
        return json.loads(json.dumps(dataclasses.asdict(item)))

    def expected_ocr(items, separator):
        parsed = [OCRDenseItem.from_dict(dict(item)) for item in items]
        joined = OCRDenseItem.join(parsed, separator)
        return as_plain_dict(parsed[0] if parsed else None), as_plain_dict(joined)

    ocr_cases = [
        ([{"bbox_2d": [10, 20, 30, 40], "text_content": "hello", "valid": True},
          {"bbox_2d": [5, 25, 35, 45], "text_content": "世界", "bbox_match": 8,
           "text_errors": None}], " "),
        ([], " "),
        ([{"bbox_2d": None, "text_content": None}], "|"),
        ([{"bbox_2d": [1, 2, 3, 4], "text_content": 0},
          {"bbox_2d": [0, 9, 5, 9], "text_content": "x", "valid": False}], ""),
        # float coordinates round-trip; valid keeps its raw value (0, "false");
        # a dict text_content renders its Python repr
        ([{"bbox_2d": [1.5, 2, 3, 4], "text_content": "a"}], " "),
        ([{"bbox_2d": [1, 2, 3, 4], "text_content": "a", "valid": 0},
          {"bbox_2d": [0, 9, 5, 9], "text_content": "b", "valid": "false"}], " "),
        ([{"bbox_2d": [1, 2, 3, 4], "text_content": {"a": 1}}], " "),
    ]
    got = run_cpp([{"op": "ocr-item", "items": items, "separator": sep}
                   for items, sep in ocr_cases])
    for (items, sep), record in zip(ocr_cases, got):
        first, joined = expected_ocr(items, sep)
        assert record["first"] == first, (items, record)
        assert record["joined"] == joined, (items, record)

    # ---- utils/decoder_utils.py find_closest_indices ----
    import numpy as np
    import numpy.typing as npt
    closest_ns = load_nodes(package / "utils/decoder_utils.py", ["find_closest_indices"],
                            {"np": np, "npt": npt})
    find_closest = closest_ns["find_closest_indices"]
    closest_cases = [
        ([0.0, 1.0, 2.0, 3.0, 4.0], [0.1, 1.9, 4.0, 4.5, -1.0, 2.5]),
        ([1.5], [0.0, 1.5, 3.0]),
        ([0.0, 0.5, 1.0], [0.25, 0.75, 1.0]),
        (list(range(0, 100, 10)), [0, 9, 15, 50, 95, 99, 100]),
    ]
    got = run_cpp([{"op": "find-closest-indices", "src": src, "dst": dst}
                   for src, dst in closest_cases])
    for (src, dst), record in zip(closest_cases, got):
        expected = [int(v) for v in find_closest(np.array(src, dtype=np.float32),
                                                 np.array(dst, dtype=np.float32))]
        assert record["indices"] == expected, (src, dst, record)

    # ---- utils/writer_utils.py JsonEncoderCustom UUID branch ----
    import uuid as uuid_module
    import json as json_module

    def expected_uuid(text):
        try:
            return ("ok", str(uuid_module.UUID(text)))
        except ValueError as error:
            return ("error", str(error))

    uuid_cases = [
        "12345678-1234-5678-9abc-def012345678",
        "12345678123456789ABCDEF012345678",
        "{12345678-1234-5678-9abc-def012345678}",
        "urn:uuid:12345678-1234-5678-9abc-def012345678",
        "123e4567-e89b-12d3-a456-426614174000",
    ]
    got = run_cpp([{"op": "json-uuid", "text": text} for text in uuid_cases])
    for text, record in zip(uuid_cases, got):
        status, expected = expected_uuid(text)
        assert status == "ok", (text, record)
        assert record["canonical"] == expected, (text, record)
    uuid_errors = ["not-a-uuid", "12345678-1234-5678-9abc-def01234567"]  # too short
    got = run_cpp([{"op": "json-uuid", "text": text} for text in uuid_errors])
    for text, record in zip(uuid_errors, got):
        status, expected = expected_uuid(text)
        assert status == "error", (text, record)
        assert record["error"] == expected, (text, record)


def main():
    compare_pipeline_backend()
    compare_portable_backends()
    compare_cosmos_xenna()
    compare_stages_text_modules()
    compare_stages_text_io()
    compare_stages_remaining()
    compare_final_misc()
    compare_utils()
    compare_video_tasks()
    compare_source_ref()
    compare_judge()
    compare_histogram()
    compare_per_extension()
    compare_url_and_substring_filters()
    compare_code_filters()
    compare_modifiers()
    compare_english_filters()
    compare_english_preset()
    compare_cli_chain()
    compare_heuristic_filters()
    compare_newline_normalizer()
    compare_auto_ids()
    compare_remove_duplicates()
    compare_chain()
    compare_split_stages()
    compare_writer_projection()
    compare_jsonl_write()
    compare_float_format()
    documents = ["", " ", "\n\n", "\xa0", "tiny", "large", "! ?", "中\u3000a", "e\u0301\x1c🙂",
                 "a\u200bb", "a bb ccc", "é", "abc def abcd", " ".join(["a"] * 50)]
    documents.extend("中" + chr(code) + "a" for code in range(sys.maxunicode + 1) if chr(code).isspace())
    rows = [{"text": text, "score": -1, "id": i} for i, text in enumerate(documents)]
    compare("word-count", WordCountFilter(), rows)
    compare("word-count", WordCountFilter(2, 4), rows, "--min", "2", "--max", "4")
    compare("word-count", WordCountFilter(4, 2), rows, "--min", "4", "--max", "2")
    compare("word-count", WordCountFilter(0, 99), rows, "--min", "0", "--max", "99")
    compare("long-word", LongWordFilter(4), rows, "--max", "4")
    compare("long-word", LongWordFilter(4), rows, "--max", "4", invert=True)
    compare("long-word", LongWordFilter(-1), rows, "--max", "-1", invert=True)
    compare("mean-word-length", MeanWordLengthFilter(), rows)
    compare("mean-word-length", MeanWordLengthFilter(0, 10), rows, "--min", "0")
    compare("mean-word-length", MeanWordLengthFilter(1.5, 2), rows, "--min", "1.5", "--max", "2")
    compare("word-count", WordCountFilter(0, 2), [{"body": "中", "tag": "x"}, {"body": "a"}],
            "--min", "0", "--max", "2", field="body", score="words")
    for data in ("\n\t\n", '{"text":null}\n', '{"text":7}\n', '{"other":"x"}\n'):
        result = cli("--filter", "word-count", input_data=data)
        assert result.returncode == 1 and not result.stdout, result
    for lang in ("ZH", "ja"):
        result = cli("--filter", "word-count", "--lang", lang, input_data='{"text":"a"}\n')
        assert result.returncode == 2 and not result.stdout, result


if __name__ == "__main__":
    main()
