// Port of class Queue from upstream cosmos-xenna v0.2.0 (streaming.py, lines 422-588) and
// actor_pool.Task. See the header for the Python -> C++ mapping and the Ray-facing parts that are
// not ported.

#include "curator/third_party/cosmos_xenna/pipelines/private/streaming_queue.h"

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <stdexcept>

namespace curator {
namespace cosmos_xenna {
namespace pipelines {
namespace streaming {

namespace {

constexpr int kStateSize = 624;
constexpr int kShiftSize = 397;
constexpr std::uint64_t kTwo53 = std::uint64_t{1} << 53;
constexpr std::uint64_t kTwo55 = std::uint64_t{1} << 55;

std::uint64_t magnitude(long long value) {
    return value < 0 ? std::uint64_t{0} - static_cast<std::uint64_t>(value) : static_cast<std::uint64_t>(value);
}

int bit_length(std::uint64_t value) {
    int bits = 0;
    while (value != 0) {
        ++bits;
        value >>= 1;
    }
    return bits;
}

// a / b for 0 < a, 0 < b, both below 2**63, rounded half-to-even to 53 bits. Long division yields
// at least 55 significant bits (plus a sticky flag for the non-zero remainder), which is enough to
// round exactly. Only uint64 arithmetic is used, so no 128-bit integer is needed.
double divide_correctly_rounded(std::uint64_t a, std::uint64_t b) {
    std::uint64_t m = a / b;
    std::uint64_t r = a % b;  // value = m + r / b, with r < b < 2**63
    int e = 0;                // value = m * 2**e (+ sticky remainder)
    while (m < kTwo55) {
        r <<= 1;  // r < b, so 2 * r fits in 64 bits
        m <<= 1;
        if (r >= b) {
            r -= b;
            m |= 1;
        }
        --e;
    }
    const bool sticky = r != 0;

    const int n = bit_length(m);  // at least 55 here
    const int t = n - 53;
    std::uint64_t keep = m >> t;
    const std::uint64_t dropped = m & ((std::uint64_t{1} << t) - 1);
    const std::uint64_t half = std::uint64_t{1} << (t - 1);
    if (dropped > half || (dropped == half && (sticky || (keep & 1U) != 0))) {
        ++keep;
    }
    e += t;
    if (keep == kTwo53) {  // rounding carried into a new bit
        keep >>= 1;
        ++e;
    }
    return std::ldexp(static_cast<double>(keep), e);
}

}  // namespace

// ---------------------------------------------------------------------------------------------
// NodeId
// ---------------------------------------------------------------------------------------------

NodeId NodeId::none() { return NodeId(true, std::string()); }

NodeId NodeId::named(std::string name) { return NodeId(false, std::move(name)); }

bool NodeId::operator==(const NodeId& other) const {
    if (is_none_ != other.is_none_) {
        return false;
    }
    return is_none_ || name_ == other.name_;
}

// ---------------------------------------------------------------------------------------------
// PyRandom: CPython's _random.Random (MT19937) with random.seed(int) and getrandbits
// ---------------------------------------------------------------------------------------------

PyRandom::PyRandom() : mti_(kStateSize + 1) { seed(0); }

PyRandom::PyRandom(long long value) : mti_(kStateSize + 1) { seed(value); }

void PyRandom::seed(long long value) {
    // CPython's random_seed for an int: abs(value) split into 32-bit words, least significant first.
    // An int of up to 2**63 needs at most two words; zero gives the single word 0.
    std::uint32_t key[2] = {0, 0};
    std::size_t words = 0;
    std::uint64_t n = magnitude(value);
    while (n != 0) {
        key[words++] = static_cast<std::uint32_t>(n & 0xffffffffU);
        n >>= 32;
    }
    if (words == 0) {
        words = 1;
    }
    init_by_array(key, words);
}

void PyRandom::init_genrand(std::uint32_t s) {
    mt_[0] = s;
    for (mti_ = 1; mti_ < kStateSize; ++mti_) {
        const std::uint32_t prev = mt_[mti_ - 1];
        mt_[mti_] = 1812433253U * (prev ^ (prev >> 30)) + static_cast<std::uint32_t>(mti_);
    }
}

void PyRandom::init_by_array(const std::uint32_t* key, std::size_t len) {
    init_genrand(19650218U);
    int i = 1;
    std::size_t j = 0;
    std::size_t k = kStateSize > len ? static_cast<std::size_t>(kStateSize) : len;
    for (; k > 0; --k) {
        const std::uint32_t prev = mt_[i - 1];
        mt_[i] = (mt_[i] ^ ((prev ^ (prev >> 30)) * 1664525U)) + key[j] + static_cast<std::uint32_t>(j);
        ++i;
        ++j;
        if (i >= kStateSize) {
            mt_[0] = mt_[kStateSize - 1];
            i = 1;
        }
        if (j >= len) {
            j = 0;
        }
    }
    for (k = kStateSize - 1; k > 0; --k) {
        const std::uint32_t prev = mt_[i - 1];
        mt_[i] = (mt_[i] ^ ((prev ^ (prev >> 30)) * 1566083941U)) - static_cast<std::uint32_t>(i);
        ++i;
        if (i >= kStateSize) {
            mt_[0] = mt_[kStateSize - 1];
            i = 1;
        }
    }
    mt_[0] = 0x80000000U;
    mti_ = kStateSize;
}

std::uint32_t PyRandom::genrand_uint32() {
    static const std::uint32_t kMag01[2] = {0x0U, 0x9908b0dfU};
    if (mti_ >= kStateSize) {
        int kk = 0;
        for (; kk < kStateSize - kShiftSize; ++kk) {
            const std::uint32_t y = (mt_[kk] & 0x80000000U) | (mt_[kk + 1] & 0x7fffffffU);
            mt_[kk] = mt_[kk + kShiftSize] ^ (y >> 1) ^ kMag01[y & 1U];
        }
        for (; kk < kStateSize - 1; ++kk) {
            const std::uint32_t y = (mt_[kk] & 0x80000000U) | (mt_[kk + 1] & 0x7fffffffU);
            mt_[kk] = mt_[kk + (kShiftSize - kStateSize)] ^ (y >> 1) ^ kMag01[y & 1U];
        }
        const std::uint32_t y = (mt_[kStateSize - 1] & 0x80000000U) | (mt_[0] & 0x7fffffffU);
        mt_[kStateSize - 1] = mt_[kShiftSize - 1] ^ (y >> 1) ^ kMag01[y & 1U];
        mti_ = 0;
    }
    std::uint32_t y = mt_[mti_++];
    y ^= (y >> 11);
    y ^= (y << 7) & 0x9d2c5680U;
    y ^= (y << 15) & 0xefc60000U;
    y ^= (y >> 18);
    return y;
}

std::uint32_t PyRandom::getrandbits(unsigned k) {
    // CPython: for k <= 32, genrand_uint32() >> (32 - k).
    return genrand_uint32() >> (32 - k);
}

long long PyRandom::randbelow(long long n) {
    // CPython _randbelow_with_getrandbits: k = n.bit_length(); redraw while r >= n.
    if (n == 0) {
        return 0;
    }
    const unsigned k = static_cast<unsigned>(bit_length(static_cast<std::uint64_t>(n)));
    std::uint32_t r = getrandbits(k);
    while (static_cast<long long>(r) >= n) {
        r = getrandbits(k);
    }
    return static_cast<long long>(r);
}

// ---------------------------------------------------------------------------------------------
// int / int
// ---------------------------------------------------------------------------------------------

double python_int_true_divide(long long numerator, long long denominator) {
    if (denominator == 0) {
        throw std::domain_error("ZeroDivisionError: division by zero");
    }
    const bool negative = (numerator < 0) != (denominator < 0);
    const std::uint64_t a = magnitude(numerator);
    const std::uint64_t b = magnitude(denominator);
    if (a == 0) {
        return negative ? -0.0 : 0.0;
    }
    // Both operands exact as doubles: IEEE division is correctly rounded already.
    const double result = (a < kTwo53 && b < kTwo53)
                              ? static_cast<double>(a) / static_cast<double>(b)
                              : divide_correctly_rounded(a, b);
    return negative ? -result : result;
}

// ---------------------------------------------------------------------------------------------
// Queue
// ---------------------------------------------------------------------------------------------

Queue::Queue(long long samples_per_task_window) : window_(samples_per_task_window) {
    if (samples_per_task_window < 0) {
        throw std::invalid_argument("maxlen must be non-negative");
    }
}

long long Queue::size() const {
    long long total = 0;
    for (const NodeQueue& node : by_node_) {
        total += static_cast<long long>(node.refs.size());
    }
    return total;
}

bool Queue::avg_samples_per_task(double* out) const {
    if (samples_per_task_.empty()) {
        return false;
    }
    long long total = 0;
    for (long long count : samples_per_task_) {
        total += count;
    }
    *out = python_int_true_divide(total, static_cast<long long>(samples_per_task_.size()));
    return true;
}

std::size_t Queue::find_or_add_node(const NodeId& node_id) {
    for (std::size_t i = 0; i < by_node_.size(); ++i) {
        if (by_node_[i].node_id == node_id) {
            return i;
        }
    }
    by_node_.push_back(NodeQueue{node_id, std::deque<ObjectHandle>()});
    return by_node_.size() - 1;
}

void Queue::record_samples(long long count) {
    // deque(maxlen=window): append drops the oldest entry when full; maxlen 0 stores nothing.
    if (window_ == 0) {
        return;
    }
    samples_per_task_.push_back(count);
    while (static_cast<long long>(samples_per_task_.size()) > window_) {
        samples_per_task_.pop_front();
    }
}

void Queue::extend(const NodeId& node_id, const std::vector<ObjectHandle>& refs) {
    // self.by_node_id[node_id].extend(refs) (streaming.py line 606). No sample count is recorded.
    const std::size_t index = find_or_add_node(node_id);
    by_node_[index].refs.insert(by_node_[index].refs.end(), refs.begin(), refs.end());
}

void Queue::add_task(const Task& task) {
    const std::size_t index = find_or_add_node(task.origin_node_id);
    long long count = 0;
    for (ObjectHandle ref : task.task_data) {
        by_node_[index].refs.push_back(ref);
        ++count;
    }
    // Only record if samples were actually added.
    if (count > 0) {
        record_samples(count);
    }
}

bool Queue::maybe_get_batch(long long stage_batch_size, PyRandom& rng, Task& out) {
    if (stage_batch_size <= 0) {
        throw std::invalid_argument("Batch size must be greater than 0");
    }
    if (size() < stage_batch_size) {
        return false;
    }

    std::vector<ObjectHandle> vals;
    std::vector<std::size_t> node_index_in_batch;  // parallel to vals: which node each ref came from

    // Non-empty nodes in insertion order, then shuffled (upstream shuffles the node ids; the
    // permutation depends only on the length, so shuffling indices gives the same order).
    std::vector<std::size_t> active;
    for (std::size_t i = 0; i < by_node_.size(); ++i) {
        if (!by_node_[i].refs.empty()) {
            active.push_back(i);
        }
    }
    rng.shuffle(active);

    std::vector<bool> emptied(by_node_.size(), false);
    while (static_cast<long long>(vals.size()) < stage_batch_size) {
        bool made_progress = false;
        std::vector<std::size_t> to_check;
        for (std::size_t index : active) {
            if (!emptied[index]) {
                to_check.push_back(index);
            }
        }
        if (to_check.empty()) {
            throw std::logic_error("No nodes to check");
        }

        for (std::size_t index : to_check) {
            std::deque<ObjectHandle>& refs = by_node_[index].refs;
            if (refs.empty()) {
                throw std::logic_error("Queue is empty");
            }
            while (!refs.empty() && static_cast<long long>(vals.size()) < stage_batch_size) {
                vals.push_back(refs.front());
                refs.pop_front();
                node_index_in_batch.push_back(index);
                made_progress = true;
            }
            if (refs.empty()) {
                emptied[index] = true;
            }
            if (static_cast<long long>(vals.size()) == stage_batch_size) {
                break;
            }
        }
        if (!made_progress) {
            // Upstream prints a warning here and the assert below then fails.
            break;
        }
    }

    if (static_cast<long long>(vals.size()) != stage_batch_size) {
        throw std::logic_error("Failed to collect exact batch size");
    }
    if (node_index_in_batch.empty()) {
        throw std::logic_error("No node IDs in batch");
    }

    // collections.Counter(...).most_common(1): counts in first-seen order; max() keeps the first
    // maximum, so a tie goes to the node that appears first in the batch.
    std::vector<std::size_t> seen;
    std::vector<long long> counts;
    for (std::size_t index : node_index_in_batch) {
        std::size_t position = 0;
        while (position < seen.size() && seen[position] != index) {
            ++position;
        }
        if (position == seen.size()) {
            seen.push_back(index);
            counts.push_back(0);
        }
        ++counts[position];
    }
    std::size_t best = 0;
    for (std::size_t position = 1; position < counts.size(); ++position) {
        if (counts[position] > counts[best]) {
            best = position;
        }
    }

    out.task_data = vals;
    out.origin_node_id = by_node_[seen[best]].node_id;
    return true;
}

std::vector<ObjectHandle> Queue::get_all_samples() {
    std::vector<ObjectHandle> all_refs;
    for (NodeQueue& node : by_node_) {
        all_refs.insert(all_refs.end(), node.refs.begin(), node.refs.end());
        node.refs.clear();
    }
    // Remove node entries that are now empty (all of them, since every queue was just cleared).
    by_node_.erase(std::remove_if(by_node_.begin(), by_node_.end(),
                                  [](const NodeQueue& node) { return node.refs.empty(); }),
                   by_node_.end());
    return all_refs;
}

}  // namespace streaming
}  // namespace pipelines
}  // namespace cosmos_xenna
}  // namespace curator
