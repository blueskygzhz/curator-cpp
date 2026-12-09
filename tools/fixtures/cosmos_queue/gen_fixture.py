#!/usr/bin/env python3
"""Generates tests/fixtures/cosmos_queue_fixture.txt by running the upstream Queue.

Development-time only. The C++ runtime never runs Python; the committed fixture is replayed by
tests/cosmos_xenna_queue_test.cc. Upstream: cosmos-xenna 0.2.0, class Queue in
cosmos_xenna/pipelines/private/streaming.py and class Task in cosmos_xenna/ray_utils/actor_pool.py.

Run from the repository root (needs the cosmos_xenna 0.2.0 package and its ray/attrs dependencies):

    python3 tools/fixtures/cosmos_queue/gen_fixture.py > tests/fixtures/cosmos_queue_fixture.txt

The output is deterministic. The operation list comes from a fixed-seed generator (a private
random.Random instance, never the module-level random that Queue uses), and Queue's random.shuffle
is driven by explicit `seed` operations.

Each output line is one operation:

    <op> => <result> | <state>

<op> is one of
    seed <int>             random.seed(int) on the global random module
    draw <k>               random.getrandbits(k), 1 <= k <= 32
    new <window>           Queue(window); on ValueError the previous queue is kept
    add <node> <refs>      add_task(Task(task_data=refs, origin_node_id=node))
    get <size>             maybe_get_batch(size)
    all                    get_all_samples()
    div <a> <b>            a / b for Python ints (int true division)
<node> is None or 'name' (name made of [A-Za-z0-9_], or empty); <refs> is [] or [i,j,...].
ObjectRef stand-ins are plain ints.

<result> is None, a value, or the exception class name (ValueError, ZeroDivisionError). Values:
    Task(task_data=[1,2],origin_node_id='n0')   (an origin of None prints as None)
    [1,2]                                       (get_all_samples)
    '%.17g' % x                                 (floats; identical text <=> identical bits)

<state> is `len=N bool=B avg=A by_node=[<node>:<refs>;...]`: len/bool are __len__/__bool__,
A is avg_samples_per_task() ('%.17g' or None), and by_node lists node entries in dict insertion
order, empty entries included.

Branch coverage measured on the upstream code while generating is printed to stderr.
"""

import collections
import importlib.metadata
import itertools
import random
import sys

from cosmos_xenna.pipelines.private import streaming
from cosmos_xenna.ray_utils import actor_pool

EXPECTED_UPSTREAM_VERSION = "0.2.0"
GENERATOR_SEED = 20260709
NUM_RANDOM_OPS = 420
NODE_NAMES = ["n0", "n1", "n2", "n3", "node_x", ""]
WINDOW_CHOICES = [0, 1, 2, 3, 4, 5, 8, 100]


class _Stats:
    """Branch counters measured on the upstream code (stderr only, not part of the fixture)."""

    def __init__(self):
        self.ops = collections.Counter()
        self.get_hit = 0
        self.get_size_1 = 0
        self.get_size_gt_1 = 0
        self.get_short_none = 0
        self.get_value_error = 0
        self.multi_node_batches = 0
        self.tie_batches = 0
        self.window_evictions = 0
        self.zero_sample_adds = 0
        self.nonempty_get_all = 0
        self.new_value_error = 0
        self.div_zero = 0


STATS = _Stats()


class _SpyCounter(collections.Counter):
    """Stands in for collections.Counter inside maybe_get_batch to observe its batch counts."""

    _counter_most_common = collections.Counter.most_common

    def most_common(self, n=None):
        counts = sorted(self.values(), reverse=True)
        if len(counts) > 1 and counts[0] == counts[1]:
            STATS.tie_batches += 1
        if len(self) > 1:
            STATS.multi_node_batches += 1
        return self._counter_most_common(n)


class Harness:
    def __init__(self):
        self.q = streaming.Queue(100)


def fmt_node(node):
    return "None" if node is None else "'" + node + "'"


def fmt_refs(refs):
    return "[" + ",".join(str(r) for r in refs) + "]"


def fmt_float(value):
    return "None" if value is None else "%.17g" % value


def fmt_task(task):
    return (
        "Task(task_data=" + fmt_refs(task.task_data) + ",origin_node_id=" + fmt_node(task.origin_node_id) + ")"
    )


def fmt_state(q):
    entries = [fmt_node(node) + ":" + fmt_refs(list(refs)) for node, refs in q.by_node_id.items()]
    return (
        f"len={len(q)} bool={bool(q)} avg={fmt_float(q.avg_samples_per_task())} "
        "by_node=[" + ";".join(entries) + "]"
    )


def parse_node(token):
    if token == "None":
        return None
    assert len(token) >= 2 and token[0] == "'" and token[-1] == "'", token
    return token[1:-1]


def parse_refs(token):
    assert token[0] == "[" and token[-1] == "]", token
    body = token[1:-1]
    return [] if body == "" else [int(x) for x in body.split(",")]


def execute(harness, op):
    """Runs one operation against the upstream code and returns its result text."""
    tok = op.split(" ")
    name = tok[0]
    STATS.ops[name] += 1
    if name == "seed":
        random.seed(int(tok[1]))
        return "None"
    if name == "draw":
        return str(random.getrandbits(int(tok[1])))
    if name == "new":
        try:
            queue = streaming.Queue(int(tok[1]))
        except ValueError:
            STATS.new_value_error += 1
            return "ValueError"
        harness.q = queue
        return "None"
    if name == "add":
        task = actor_pool.Task(task_data=parse_refs(tok[2]), origin_node_id=parse_node(tok[1]))
        q = harness.q
        window = q._samples_per_task.maxlen
        before = len(q._samples_per_task)
        if not task.task_data:
            STATS.zero_sample_adds += 1
        q.add_task(task)
        if task.task_data and window > 0 and before == window:
            STATS.window_evictions += 1
        return "None"
    if name == "get":
        size = int(tok[1])
        q = harness.q
        size_before = len(q)
        saved_counter = collections.Counter
        collections.Counter = _SpyCounter  # maybe_get_batch looks up collections.Counter at call time
        try:
            batch = q.maybe_get_batch(size)
        except ValueError:
            STATS.get_value_error += 1
            return "ValueError"
        finally:
            collections.Counter = saved_counter
        if batch is None:
            assert size_before < size
            STATS.get_short_none += 1
            return "None"
        STATS.get_hit += 1
        if size == 1:
            STATS.get_size_1 += 1
        else:
            STATS.get_size_gt_1 += 1
        return fmt_task(batch)
    if name == "all":
        refs = harness.q.get_all_samples()
        if refs:
            STATS.nonempty_get_all += 1
        return fmt_refs(refs)
    if name == "div":
        try:
            return "%.17g" % (int(tok[1]) / int(tok[2]))
        except ZeroDivisionError:
            STATS.div_zero += 1
            return "ZeroDivisionError"
    raise AssertionError("unknown op: " + op)


def curated_ops():
    """Hand-written cases for branches that the random part might miss."""
    return [
        "seed 12345",
        "new 100",
        "get 1",  # empty queue: len < size -> None
        "get 0",  # ValueError (checked before the length)
        "get -2",
        "add 'n0' []",  # zero-sample task still creates the node entry
        "get 1",
        "add 'n0' [1]",
        "get 1",  # single active node, batch of one
        "add 'n1' [2,3]",
        "add None [4]",
        "add 'n0' [5,6,7]",
        "get 1",
        "get 2",
        "get 6",
        "get 7",  # exactly the remaining length
        "get 8",  # more than the remaining length -> None
        "add '' [8,9]",
        "all",  # get_all_samples: drains and drops every node entry
        "all",
        "new -1",  # ValueError: window must be non-negative, queue unchanged
        "new 3",  # window smaller than the number of adds below
        "add 'a' [10,11]",
        "add 'b' [12]",
        "add 'a' [13,14,15]",  # evicts the oldest sample count
        "add 'c' [16]",  # evicts again
        "get 2",
        "get 2",
        "get 2",
        "get 5",
        "new 0",  # window 0: samples are never recorded, avg stays None
        "add 'z' [40,41]",
        "get 1",
        "new 1",
        "add 'x' [20,21]",
        "add 'y' [22,23]",
        "get 4",  # x and y each contribute 2: most-common tie
        "add 'x' [30,31,32]",
        "add 'y' [33]",
        "get 2",
        "get 3",
        "get 4",
        "new 100",
        "add 'x' [50,51]",
        "add 'y' [52,53]",
        "add 'w' [54]",
        "get 3",  # three nodes in one batch
        "all",
        "seed -5",  # random.seed uses abs(value)
        "draw 32",
        "seed 5",
        "draw 32",
        "seed 4294967296",  # two 32-bit key words
        "draw 17",
        "seed 0",
        "draw 1",
        "draw 8",
        "div 9007199254740993 1",  # 2**53+1 is a tie -> even
        "div 9007199254740995 1",  # 2**53+3 is a tie -> up to even
        "div 9007199254740993 3",
        "div 1 3",
        "div -7 2",
        "div 0 -5",
        "div -9223372036854775808 1",
        "div 9223372036854775807 3",
        "div 1 9223372036854775807",
        "div 4611686018427387905 2",
        "div 5 0",
        "new 100",
        "add 'n0' [60]",
        "get 1",
    ]


def _random_int(gen, allow_zero=False):
    bits = gen.randint(0, 63)
    value = gen.randint(0, (1 << bits) - 1) if bits else 0
    if gen.random() < 0.5:
        value = -value
    if value == 0 and not allow_zero:
        value = 1
    return value


def random_ops(gen, harness):
    """Yields a random mix of operations. Sizes depend on the live queue length (same process)."""
    next_ref = 1000
    for _ in range(NUM_RANDOM_OPS):
        roll = gen.random()
        length = len(harness.q)
        if roll < 0.36:
            node = gen.choice(["None"] + ["'" + n + "'" for n in NODE_NAMES])
            count = gen.choice([0, 0, 1, 1, 2, 2, 3, 4, 6])
            refs = list(range(next_ref, next_ref + count))
            next_ref += count
            yield "add " + node + " " + fmt_refs(refs)
        elif roll < 0.72:
            pick = gen.random()
            if pick < 0.15:
                size = 1
            elif pick < 0.30:
                size = max(1, length)
            elif pick < 0.40:
                size = length + 1
            elif pick < 0.45:
                size = gen.choice([0, -1, -7])
            else:
                size = gen.randint(1, max(1, length))
            yield "get %d" % size
        elif roll < 0.76:
            yield "all"
        elif roll < 0.82:
            window = -1 if gen.random() < 0.05 else gen.choice(WINDOW_CHOICES)
            yield "new %d" % window
        elif roll < 0.86:
            yield "seed %d" % gen.choice([gen.randint(-10**6, 10**6), 2**40 + 3, -(2**33), 7])
        elif roll < 0.91:
            yield "draw %d" % gen.randint(1, 32)
        else:
            yield "div %d %d" % (_random_int(gen), _random_int(gen, allow_zero=True))


def main():
    version = importlib.metadata.version("cosmos_xenna")
    if version != EXPECTED_UPSTREAM_VERSION:
        sys.exit(f"cosmos_xenna {version} found, expected {EXPECTED_UPSTREAM_VERSION}")

    gen = random.Random(GENERATOR_SEED)
    harness = Harness()
    lines = [
        f"# cosmos-xenna {EXPECTED_UPSTREAM_VERSION} streaming.Queue / actor_pool.Task, generated by",
        "# tools/fixtures/cosmos_queue/gen_fixture.py. Replayed by tests/cosmos_xenna_queue_test.cc.",
    ]
    steps = 0
    # random_ops reads the live queue length when it yields, so ops are produced lazily.
    for op in itertools.chain(curated_ops(), random_ops(gen, harness)):
        result = execute(harness, op)
        lines.append(f"{op} => {result} | {fmt_state(harness.q)}")
        steps += 1

    sys.stdout.write("\n".join(lines) + "\n")
    _report(steps)


def _report(steps):
    s = STATS
    sys.stderr.write(
        f"steps={steps} ops={dict(s.ops)}\n"
        f"get: hit={s.get_hit} (size1={s.get_size_1}, size>1={s.get_size_gt_1}) "
        f"short->None={s.get_short_none} ValueError={s.get_value_error}\n"
        f"multi-node batches={s.multi_node_batches} most-common ties={s.tie_batches}\n"
        f"window evictions={s.window_evictions} zero-sample adds={s.zero_sample_adds} "
        f"non-empty all={s.nonempty_get_all}\n"
        f"new ValueError={s.new_value_error} div ZeroDivisionError={s.div_zero}\n"
    )


if __name__ == "__main__":
    main()
