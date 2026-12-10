#!/usr/bin/env python3
"""Generates tests/fixtures/cosmos_stages_fixture.txt by running the upstream AddId, JsonlReader and Filter stages.

Development-time only. The C++ runtime never runs Python; the committed fixture is replayed case by case by
tests/stage_fixture_test.cc, which rebuilds each stage from its registry class name and JSON config (as a Ray
worker does) and compares its output with the upstream bytes. Upstream: nemo_curator/stages/text/modules/add_id.py
(AddId.process), nemo_curator/stages/text/io/reader/jsonl.py (JsonlReaderStage.read_data) and
nemo_curator/stages/text/filters/score_filter.py (Filter.process), with the heuristic DocumentFilters from
nemo_curator/stages/text/filters/heuristic/string.py. The stage code is the upstream code, unmodified.

Run from the repository root (needs the nemo_curator sources, pandas and pyarrow; ray is not needed, because the
data paths of the three stages are plain pandas/pyarrow code and their process/read_data methods are called
directly):

    python3 tools/fixtures/cosmos_stages/gen_fixture.py > tests/fixtures/cosmos_stages_fixture.txt

The output is deterministic: no random numbers, no clock, no temporary paths in the output. Each line is one case:

    <Class> <config-json> <input-json> => <expected-json>

<Class> is AddId, JsonlReader or Filter. <config-json> is the stage's JSON config object, the registry config the
C++ stage is built from. <input-json> is the input JSONL text as one JSON string. <expected-json> is either the
upstream output as one JSON string of JSONL text, or an error as the JSON string "ERR <ExceptionName> <message>".
Lines starting with '#' are comments.

Upstream inputs and the documented mapping:
  * AddId: upstream numbers the rows of one task under that task's task_id. The Ray path gives the barrier stage the
    whole input as one batch under the root task id, so the fixture runs upstream with task_id "0" (the id the
    EmptyTask root carries). Upstream's default task_id is "" and gives "_<i>" ids; the Ray path never produces an
    empty task id, so those cases are not in the fixture.
  * JsonlReader: upstream reads files. The fixture writes the input records to a temporary JSONL file and calls
    JsonlReaderStage.read_data on it, the pyarrow reader upstream uses for a file group. The C++ stage is handed the
    records the driver already read, so the fixture compares the column projection.
  * Filter: the input batch already carries the score columns; upstream Filter does not compute scores.

Serialisation: upstream frames are rendered with pandas to_json(lines=True, orient="records", force_ascii=False),
the rendering the upstream JsonlWriter uses, so the expected text is the byte form the C++ JSONL writer must
reproduce. An empty output frame renders as the empty string, which is what the CLI writes for no records.
"""

import io
import json
import os
import sys
import tempfile
from pathlib import Path

import pandas as pd

ROOT_TASK_ID = "0"


def find_upstream():
    override = os.environ.get("CURATOR_UPSTREAM_ROOT")
    if override:
        return Path(override)
    # The repository sits next to the upstream checkout: <workspace>/curator-cpp and <workspace>/Curator.
    repo = Path(__file__).resolve().parents[3]
    for candidate in (repo.parent / "Curator", repo / "Curator"):
        if (candidate / "nemo_curator").is_dir():
            return candidate
    sys.exit("nemo_curator sources not found (set CURATOR_UPSTREAM_ROOT)")


sys.path.insert(0, str(find_upstream()))

from nemo_curator.stages.text.filters.heuristic.string import (  # noqa: E402
    MeanWordLengthFilter,
    WordCountFilter,
)
from nemo_curator.stages.text.filters.score_filter import Filter  # noqa: E402
from nemo_curator.stages.text.io.reader.jsonl import JsonlReaderStage  # noqa: E402
from nemo_curator.stages.text.modules.add_id import AddId  # noqa: E402
from nemo_curator.tasks import DocumentBatch  # noqa: E402


def jsonl_text(rows):
    return "".join(json.dumps(row, ensure_ascii=False) + "\n" for row in rows)


def render(frame):
    """The upstream JSONL rendering of an output frame. No rows is one newline, the CLI's "no records" form."""
    if len(frame) == 0:
        return "\n"
    return frame.to_json(lines=True, orient="records", force_ascii=False)


def batch_of(text):
    """The upstream batch for a JSONL input: pandas' JSON-lines dtype inference, task_id = root."""
    frame = pd.read_json(io.StringIO(text), lines=True) if text.strip() else pd.DataFrame()
    batch = DocumentBatch(dataset_name="fixture", data=frame)
    batch.task_id = ROOT_TASK_ID
    return batch


def run_add_id(config, text):
    try:
        out = AddId(**config).process(batch_of(text)).to_pandas()
    except ValueError as error:
        return f"ERR ValueError {error}"
    return render(out)


def run_filter(upstream_kwargs, text):
    try:
        out = Filter(**upstream_kwargs).process(batch_of(text)).to_pandas()
    except (ValueError, KeyError, TypeError) as error:
        return f"ERR {type(error).__name__} {error}"
    return render(out)


def run_reader(config, text, tmp_dir):
    path = Path(tmp_dir) / "input.jsonl"
    path.write_text(text, encoding="utf-8")
    stage = JsonlReaderStage(fields=config.get("fields"))
    try:
        table = stage.read_data([str(path)], {}, config.get("fields"))
    except ValueError as error:
        # Upstream embeds the temporary path in its message; the fixture keeps the stable prefix only.
        message = str(error).split(" in task ", 1)[0]
        return f"ERR ValueError {message}"
    return render(table.to_pandas())


BASE = [
    {"id": 1, "text": "one two three", "wc": 3, "mw": 3.4},
    {"id": 2, "text": "a", "wc": 1, "mw": 1.0},
    {"id": 3, "text": "ab cd ef gh", "wc": 4, "mw": 2.5},
    {"id": 4, "text": "x y", "wc": 2, "mw": 1.5},
    {"id": 5, "text": "p q r s t u v", "wc": 7, "mw": 4.25},
]
NULLY = [
    {"id": 1, "text": "hello world", "wc": 2},
    {"id": 2, "text": None, "wc": None},
    {"id": 3, "text": "a b c", "wc": 3},
]
WORDS = [{"text": "t"}, {"text": "u v"}]
SPARSE = [
    {"id": 1, "text": "a", "extra": "x"},
    {"id": 2, "extra": "y"},
    {"id": 3, "text": "c"},
]


def add_id_cases():
    """(config, input rows) for AddId; the config is passed to upstream as keyword arguments."""
    cases = []
    configs = [
        {"id_field": "uid"},
        {"id_field": "uid", "id_prefix": "run"},
        {"id_field": "uid", "id_prefix": None},
        {"id_field": "uid", "id_prefix": ""},
        {"id_field": "uid", "id_prefix": "doc-set_1"},
        {"id_field": "uid", "overwrite": True},
        {"id_field": "id", "overwrite": True},
        {"id_field": "id", "overwrite": False, "id_prefix": "p"},
    ]
    for config in configs:
        for rows in [BASE[:1], BASE, SPARSE, WORDS]:
            cases.append((config, rows))
    cases.append(({"id_field": "id"}, BASE))
    cases.append(({"id_field": "id", "id_prefix": "p"}, BASE))
    cases.append(({"id_field": "text", "id_prefix": "t"}, NULLY))
    cases.append(({"id_field": "uid", "id_prefix": "é中/😀"}, WORDS))
    cases.append(({"id_field": "uid"}, []))
    return cases


def reader_cases():
    """(config, input rows) for JsonlReader; config is the registry config (fields)."""
    cases = []
    configs = [
        {"fields": None},
        {"fields": ["id"]},
        {"fields": ["text", "id"]},
        {"fields": ["id", "text", "wc"]},
        {"fields": ["extra", "id"]},
        {"fields": ["id", "absent"]},
        {"fields": ["absent"]},
    ]
    for config in configs:
        for rows in [BASE, SPARSE, NULLY]:
            cases.append((config, rows))
    return cases


def filter_cases():
    """(registry config, upstream kwargs, input rows) for Filter."""
    wc_2_3 = {"filter_fn": WordCountFilter(2, 3), "filter_field": "wc"}
    chain_filters = [{"filter": "word-count", "min": "2", "max": "5"},
                     {"filter": "mean-word-length", "min": "1.5", "max": "4"}]
    chain_upstream = {"filter_fn": [WordCountFilter(2, 5), MeanWordLengthFilter(1.5, 4.0)],
                      "filter_field": ["wc", "mw"], "invert": [False, True]}
    chain_config = {"filter_fn": chain_filters, "filter_field": ["wc", "mw"], "invert": [False, True]}
    chain_no_invert_config = {"filter_fn": chain_filters, "filter_field": ["wc", "mw"],
                              "invert": [False, False]}
    cases = [
        ({"filter_fn": {"filter": "word-count", "min": "2", "max": "3"}, "filter_field": "wc"}, wc_2_3, BASE),
        ({"filter_fn": {"filter": "word-count", "min": "2", "max": "3"}, "filter_field": "wc", "invert": True},
         {**wc_2_3, "invert": True}, BASE),
        ({"filter_fn": {"filter": "word-count", "min": "2", "max": "3"}, "filter_field": "wc"}, wc_2_3, NULLY),
        ({"filter_fn": {"filter": "word-count", "min": "2", "max": "3"}, "filter_field": "wc", "invert": True},
         {**wc_2_3, "invert": True}, NULLY),
        ({"filter_fn": {"filter": "word-count", "min": "2", "max": "3"}, "filter_field": "wc"}, wc_2_3, []),
        ({"filter_fn": {"filter": "word-count", "min": "100"}, "filter_field": "wc"},
         {"filter_fn": WordCountFilter(100, 100000), "filter_field": "wc"}, BASE),
        ({"filter_fn": {"filter": "word-count"}, "filter_field": "absent"},
         {"filter_fn": WordCountFilter(), "filter_field": "absent"}, BASE),
        ({"filter_fn": {"filter": "mean-word-length", "min": "2", "max": "4"}, "filter_field": "mw"},
         {"filter_fn": MeanWordLengthFilter(2, 4), "filter_field": "mw"}, BASE),
        ({"filter_fn": {"filter": "mean-word-length", "min": "2", "max": "4"}, "filter_field": "mw",
          "invert": True},
         {"filter_fn": MeanWordLengthFilter(2, 4), "filter_field": "mw", "invert": True}, NULLY),
        (chain_config, chain_upstream, BASE),
        (chain_no_invert_config, {**chain_upstream, "invert": [False, False]}, BASE),
        (chain_config, chain_upstream, NULLY),
        (chain_config, chain_upstream, []),
        ({"filter_fn": [{"filter": "word-count", "min": "2", "max": "5"},
                        {"filter": "mean-word-length", "min": "1.5", "max": "4"}],
          "filter_field": ["wc", "mw"], "invert": True},
         {"filter_fn": [WordCountFilter(2, 5), MeanWordLengthFilter(1.5, 4.0)],
          "filter_field": ["wc", "mw"], "invert": [True, True]}, BASE),
        ({"filter_fn": [{"filter": "word-count", "min": "2", "max": "5"},
                        {"filter": "mean-word-length", "min": "1.5", "max": "4"}],
          "filter_field": ["wc", "wc"]},
         {"filter_fn": [WordCountFilter(2, 5), MeanWordLengthFilter(1.5, 4.0)],
          "filter_field": ["wc", "wc"]}, BASE),
    ]
    return cases


def main():
    out = sys.stdout
    out.write("# Upstream AddId, JsonlReader and Filter outputs, generated by\n")
    out.write("# tools/fixtures/cosmos_stages/gen_fixture.py. Replayed by tests/stage_fixture_test.cc.\n")
    count = 0

    def emit(stage, config, rows, expected):
        nonlocal count
        text = jsonl_text(rows)
        out.write(f"{stage} {json.dumps(config, ensure_ascii=False)} {json.dumps(text, ensure_ascii=False)}"
                  f" => {json.dumps(expected, ensure_ascii=False)}\n")
        count += 1

    for config, rows in add_id_cases():
        emit("AddId", config, rows, run_add_id(config, jsonl_text(rows)))
    with tempfile.TemporaryDirectory() as tmp_dir:
        for config, rows in reader_cases():
            emit("JsonlReader", config, rows, run_reader(config, jsonl_text(rows), tmp_dir))
    for config, upstream_kwargs, rows in filter_cases():
        emit("Filter", config, rows, run_filter(upstream_kwargs, jsonl_text(rows)))
    sys.stderr.write(f"cases={count}\n")


if __name__ == "__main__":
    main()
