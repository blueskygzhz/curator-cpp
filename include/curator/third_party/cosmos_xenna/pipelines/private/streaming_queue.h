// Port of class Queue from upstream cosmos-xenna v0.2.0
// cosmos_xenna/pipelines/private/streaming.py (lines 422-588), together with its data structure
// actor_pool.Task (cosmos_xenna/ray_utils/actor_pool.py, line 210).
//
// Python -> C++ mapping:
//   ray.ObjectRef[T]           -> ObjectHandle (std::int64_t). The queue never inspects a ref, so the
//                                 caller passes the handle that stands for the Ray object. Refs are
//                                 kept in FIFO order exactly as upstream.
//   str | None (origin node)   -> NodeId (is_none flag + name). None and '' are different keys.
//   defaultdict(deque) by_node -> std::vector<NodeQueue> in first-insertion order, so iteration
//                                 matches dict order. Like defaultdict, add_task creates the entry
//                                 even when the task has no refs.
//   deque(maxlen=w)            -> std::deque<long long> with the same eviction (oldest dropped on
//                                 append when full; w == 0 never stores anything).
//   random.shuffle (global RNG) -> PyRandom, an MT19937 reproducing CPython's random.seed(int),
//                                 getrandbits(k) and _randbelow. The RNG is an explicit parameter of
//                                 maybe_get_batch, because upstream shares one module-level RNG.
//   int / int                  -> python_int_true_divide, correctly rounded like CPython.
//   collections.Counter        -> first-seen counting; ties go to the node seen first in the batch.
//   ValueError                 -> std::invalid_argument; ZeroDivisionError -> std::domain_error.
//   Optional[...] returns      -> bool result plus out parameter.
//
// Not ported: the Ray-facing parts. Queue itself never calls ray.get/ray.wait; upstream only wraps
// get_all_samples() in ray.get at its caller (streaming.py run_pipeline). The rest of Queue is
// ported in full. The no-progress warning print in maybe_get_batch (unreachable with one thread) is
// not printed; the exact-size check that follows throws std::logic_error, as upstream's assert does.

#ifndef CURATOR_THIRD_PARTY_COSMOS_XENNA_PIPELINES_PRIVATE_STREAMING_QUEUE_H
#define CURATOR_THIRD_PARTY_COSMOS_XENNA_PIPELINES_PRIVATE_STREAMING_QUEUE_H

#include <cstddef>
#include <cstdint>
#include <deque>
#include <string>
#include <utility>
#include <vector>

namespace curator {
namespace cosmos_xenna {
namespace pipelines {
namespace streaming {

// Stand-in for ray.ObjectRef.
using ObjectHandle = std::int64_t;

// Origin node id: Python str or None (the default is None).
class NodeId {
public:
    NodeId() : is_none_(true) {}

    static NodeId none();
    static NodeId named(std::string name);

    bool is_none() const { return is_none_; }
    const std::string& name() const { return name_; }

    bool operator==(const NodeId& other) const;
    bool operator!=(const NodeId& other) const { return !(*this == other); }

private:
    NodeId(bool is_none, std::string name) : is_none_(is_none), name_(std::move(name)) {}

    bool is_none_;
    std::string name_;
};

// actor_pool.Task: the refs of one task and where their data resides.
struct Task {
    std::vector<ObjectHandle> task_data;
    NodeId origin_node_id;
};

// Python's random module generator (MT19937 with CPython's seeding and draw helpers), so that
// random.shuffle produces the same permutations as upstream after random.seed(n).
class PyRandom {
public:
    // Seeded with 0. CPython seeds from os.urandom by default; a fixed seed keeps runs reproducible.
    PyRandom();
    // random.seed(value) for an int. Like CPython, the magnitude is used: seed(-n) == seed(n).
    explicit PyRandom(long long value);

    void seed(long long value);
    // random.getrandbits(k) for 1 <= k <= 32.
    std::uint32_t getrandbits(unsigned k);
    // random._randbelow_with_getrandbits(n) for n >= 0 (0 when n == 0).
    long long randbelow(long long n);

    // random.shuffle(x) without a custom random function.
    template <typename T>
    void shuffle(std::vector<T>& x) {
        for (std::size_t m = x.size(); m > 1; --m) {
            const std::size_t j = static_cast<std::size_t>(randbelow(static_cast<long long>(m)));
            std::swap(x[m - 1], x[j]);
        }
    }

private:
    void init_genrand(std::uint32_t s);
    void init_by_array(const std::uint32_t* key, std::size_t len);
    std::uint32_t genrand_uint32();

    std::uint32_t mt_[624];
    int mti_;
};

// Python int / int (true division) for values in the long long range. Correctly rounded
// (round-half-even), the same result as CPython. Throws std::domain_error for a zero denominator.
double python_int_true_divide(long long numerator, long long denominator);

// Port of the Queue class. The sample-count window and the per-node queues are the only state.
class Queue {
public:
    // Queue(samples_per_task_window). Throws std::invalid_argument for a negative window, like
    // deque(maxlen=-1).
    explicit Queue(long long samples_per_task_window = 100);

    // __bool__ and __len__.
    explicit operator bool() const { return size() > 0; }
    long long size() const;

    // avg_samples_per_task(): returns false for None (no sample counts recorded), otherwise stores
    // sum / count (Python true division) in *out.
    bool avg_samples_per_task(double* out) const;

    // add_task(task). Records the sample count only when the task has refs.
    void add_task(const Task& task);

    // by_node_id[node_id].extend(refs) (streaming.py line 606, the initial input). Unlike add_task, no sample
    // count is recorded, and a node entry is created even when refs is empty, as defaultdict does.
    void extend(const NodeId& node_id, const std::vector<ObjectHandle>& refs);

    // maybe_get_batch(stage_batch_size). Returns false for None. Throws std::invalid_argument for a
    // non-positive batch size. The shuffle of active nodes draws from rng.
    bool maybe_get_batch(long long stage_batch_size, PyRandom& rng, Task& out);

    // get_all_samples(): returns every ref in node order, then removes all node entries.
    std::vector<ObjectHandle> get_all_samples();

    struct NodeQueue {
        NodeId node_id;
        std::deque<ObjectHandle> refs;
    };
    // by_node_id in insertion order (read-only view).
    const std::vector<NodeQueue>& by_node_id() const { return by_node_; }

private:
    std::size_t find_or_add_node(const NodeId& node_id);
    void record_samples(long long count);

    long long window_;
    std::vector<NodeQueue> by_node_;
    std::deque<long long> samples_per_task_;
};

}  // namespace streaming
}  // namespace pipelines
}  // namespace cosmos_xenna
}  // namespace curator

#endif  // CURATOR_THIRD_PARTY_COSMOS_XENNA_PIPELINES_PRIVATE_STREAMING_QUEUE_H
