// Scheduling logic of upstream cosmos-xenna v0.2.0 ActorPool (cosmos_xenna/ray_utils/actor_pool.py),
// ported without the Ray calls. Each function names the upstream lines it reproduces; see the header
// for the boundary and for what is not ported.

#include "curator/third_party/cosmos_xenna/ray_utils/actor_pool.h"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <map>
#include <set>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace curator {
namespace cosmos_xenna {
namespace ray_utils {
namespace {

// _MAX_QUEUED_TASK_METADATAS (line 48).
constexpr std::size_t kMaxQueuedTaskMetadatas = 10000;

double wall_clock_seconds() {
    return std::chrono::duration<double>(std::chrono::system_clock::now().time_since_epoch()).count();
}

// grouping.split_by_chunk_size (utils/grouping.py) for a chunk size <= 0 would loop forever (the
// counter never reaches the size); the pool's max_tasks_to_poll_per_chunk defaults to 8, and a
// non-positive value is read as one reference per ray.wait call.
std::vector<std::vector<std::size_t>> split_by_chunk_size(std::size_t count, long long chunk_size) {
    std::vector<std::vector<std::size_t>> chunks;
    const std::size_t size = chunk_size > 0 ? static_cast<std::size_t>(chunk_size) : 1;
    for (std::size_t begin = 0; begin < count; begin += size) {
        std::vector<std::size_t> chunk;
        const std::size_t end = std::min(count, begin + size);
        for (std::size_t i = begin; i < end; ++i) {
            chunk.push_back(i);
        }
        chunks.push_back(chunk);
    }
    return chunks;
}

std::string actor_label(const ReadyActor& actor) { return actor.worker_id(); }

// C(n, k) rounded to the nearest double. Upstream computes math.comb(n, i) exactly and converts it to float
// when it multiplies (stats.binom_cdf); this does the same with base 2^32 limbs, so the rounding matches.
// C(n, j + 1) = C(n, j) * (n - j) / (j + 1) is an exact division at every step.
double binomial_coefficient_as_double(std::uint64_t n, std::uint64_t k) {
    if (n > 0xffffffffULL) {
        throw std::out_of_range("binom_cdf: n must fit in 32 bits");
    }
    std::vector<std::uint32_t> limbs(1, 1u);
    for (std::uint64_t j = 0; j < k; ++j) {
        const std::uint64_t factor = n - j;
        std::uint64_t carry = 0;
        for (std::size_t i = 0; i < limbs.size(); ++i) {
            const std::uint64_t cur = static_cast<std::uint64_t>(limbs[i]) * factor + carry;
            limbs[i] = static_cast<std::uint32_t>(cur & 0xffffffffULL);
            carry = cur >> 32;
        }
        while (carry != 0) {
            limbs.push_back(static_cast<std::uint32_t>(carry & 0xffffffffULL));
            carry >>= 32;
        }
        const std::uint64_t divisor = j + 1;
        std::uint64_t remainder = 0;
        for (std::size_t i = limbs.size(); i-- > 0;) {
            const std::uint64_t cur = (remainder << 32) | limbs[i];
            limbs[i] = static_cast<std::uint32_t>(cur / divisor);
            remainder = cur % divisor;
        }
        while (limbs.size() > 1 && limbs.back() == 0) {
            limbs.pop_back();
        }
    }
    std::size_t bits = 0;
    for (std::size_t i = limbs.size(); i-- > 0;) {
        if (limbs[i] != 0) {
            std::uint32_t top = limbs[i];
            std::size_t width = 0;
            while (top != 0) {
                top >>= 1;
                ++width;
            }
            bits = 32 * i + width;
            break;
        }
    }
    auto bit_at = [&limbs](std::size_t index) -> std::uint64_t { return (limbs[index / 32] >> (index % 32)) & 1u; };
    if (bits <= 64) {
        std::uint64_t value = 0;
        for (std::size_t b = bits; b-- > 0;) {
            value = (value << 1) | bit_at(b);
        }
        return static_cast<double>(value);
    }
    // Keep the 64 most significant bits, and fold every lower bit into bit 0 as a sticky bit. Rounding to 53 bits
    // looks at bits 0..10 of the 64, so this keeps the round-half-even decision exact.
    const std::size_t shift = bits - 64;
    std::uint64_t top = 0;
    for (std::size_t b = 0; b < 64; ++b) {
        top |= bit_at(shift + b) << b;
    }
    bool sticky = false;
    for (std::size_t b = 0; b < shift && !sticky; ++b) {
        sticky = bit_at(b) != 0;
    }
    if (sticky) {
        top |= 1u;
    }
    return std::ldexp(static_cast<double>(top), static_cast<int>(shift));
}

// stats.binom_cdf (utils/stats.py): P(X <= k) for X ~ Binomial(n, p), with the same edge cases in the same order.
double binom_cdf(long long k, long long n, double p) {
    if (k < 0) {
        return 0.0;
    }
    if (k >= n) {
        return 1.0;
    }
    if (p == 0.0) {
        return 1.0;
    }
    if (p == 1.0) {
        return 0.0;
    }
    double cumulative = 0.0;
    for (long long i = 0; i <= k; ++i) {
        // comb * math.pow(p, i) * math.pow(1 - p, n - i), accumulated in order.
        const double comb = binomial_coefficient_as_double(static_cast<std::uint64_t>(n), static_cast<std::uint64_t>(i));
        const double prob_term = comb * std::pow(p, static_cast<double>(i)) * std::pow(1.0 - p, static_cast<double>(n - i));
        cumulative += prob_term;
    }
    return std::max(0.0, std::min(1.0, cumulative));
}

}  // namespace

// ---- _Slot (lines 61-75) ------------------------------------------------------------------------

const SlotData& Slot::get_task() const {
    // assert self.task is not None (line 71)
    if (!has_task_) {
        throw std::logic_error("slot has no task");
    }
    return task_;
}

void Slot::clear_task() {
    // self.task = None (line 75)
    has_task_ = false;
    task_ = SlotData();
}

void Slot::set_task(const SlotData& task) {
    has_task_ = true;
    task_ = task;
}

// ---- _ReadyActor (lines 78-148) -----------------------------------------------------------------

ReadyActor::ReadyActor(ActorSpec actor_spec, std::string group_id, std::size_t slot_count, double started_at,
                       double idle_since)
    : spec_(std::move(actor_spec)),
      worker_group_id_(std::move(group_id)),
      start_time_(started_at),
      has_idle_time_(true),
      idle_time_(idle_since) {
    // for _ in range(self._slots_per_actor): new_actor.slots.append(_Slot(None)) (lines 875-876)
    for (std::size_t i = 0; i < slot_count; ++i) {
        slots_.emplace_back();
    }
    // new_actor.last_became_idle_time = time.time() (line 879)
}

std::size_t ReadyActor::num_used_slots() const {
    // len([x for x in self.slots if x.has_task]) (lines 108-109)
    std::size_t used = 0;
    for (const Slot& entry : slots_) {
        if (entry.has_task()) {
            ++used;
        }
    }
    return used;
}

std::size_t ReadyActor::num_empty_slots() const {
    // self.num_slots - self.num_used_slots (lines 112-113)
    return slots_.size() - num_used_slots();
}

std::vector<std::size_t> ReadyActor::used_slot_indices() const {
    // [x for x in self.slots if x.has_task] (lines 120-121)
    std::vector<std::size_t> out;
    for (std::size_t i = 0; i < slots_.size(); ++i) {
        if (slots_[i].has_task()) {
            out.push_back(i);
        }
    }
    return out;
}

std::vector<std::size_t> ReadyActor::idle_slot_indices() const {
    // [x for x in self.slots if not x.has_task] (lines 124-125)
    std::vector<std::size_t> out;
    for (std::size_t i = 0; i < slots_.size(); ++i) {
        if (!slots_[i].has_task()) {
            out.push_back(i);
        }
    }
    return out;
}

void ReadyActor::maybe_resize_num_slots_per_actor(std::size_t new_slots_per_actor) {
    // lines 130-138
    if (slots_.size() == new_slots_per_actor) {
        return;
    }
    if (slots_.size() < new_slots_per_actor) {
        // One slot per call, as upstream appends exactly one _Slot(None).
        slots_.emplace_back();
    } else {
        throw std::runtime_error("Decreasing the number of slots per actor is not supported yet.");
    }
}

void ReadyActor::set_last_became_idle_time(double time) {
    has_idle_time_ = true;
    idle_time_ = time;
}

void ReadyActor::clear_last_became_idle_time() { has_idle_time_ = false; }

// ---- _WorkerGroup (lines 297-317) ---------------------------------------------------------------

WorkerGroup::WorkerGroup(WorkerGroupSpec worker_group_spec, WorkerGroupState initial_state)
    : id_(std::move(worker_group_spec.id)),
      allocation_nodes_(std::move(worker_group_spec.allocation_nodes)),
      allocation_gpu_indices_(std::move(worker_group_spec.allocation_gpu_indices)),
      actors_(std::move(worker_group_spec.actors)),
      state_(initial_state) {}

WorkerGroupSpec WorkerGroup::spec() const {
    WorkerGroupSpec out;
    out.id = id_;
    out.allocation_nodes = allocation_nodes_;
    out.allocation_gpu_indices = allocation_gpu_indices_;
    out.actors = actors_;
    return out;
}

// ---- ActorRuntime defaults (SPMD rendezvous, lines 368-391) -------------------------------------

std::string ActorRuntime::get_node_ip_address(const std::string& node_id) {
    throw std::runtime_error("this ActorRuntime cannot look up the IP address of node " + node_id);
}

long long ActorRuntime::pick_unused_port(const std::string& node_id) {
    throw std::runtime_error("this ActorRuntime cannot pick a port on node " + node_id);
}

NcclRendevousParams ActorRuntime::pick_rendezvous(const std::string& node_id, const std::set<long long>& used_ports) {
    // ip = ray.util.get_node_ip_address() (line 386)
    const std::string ip = get_node_ip_address(node_id);
    // for _ in range(100): port = portpicker.pick_unused_port() (lines 387-388)
    for (int attempt = 0; attempt < 100; ++attempt) {
        const long long port = pick_unused_port(node_id);
        // if port not in already_used_ports: return NcclRendevousParams(...) (lines 389-390)
        if (used_ports.count(port) == 0) {
            NcclRendevousParams params;
            params.master_addr = ip;
            params.master_port = port;
            return params;
        }
    }
    // raise RuntimeError(...) (line 391)
    throw std::runtime_error("Unable to find available port for NCCL rendezvous on node " + node_id);
}

// ---- NodePortRegistry and ClusterPortRegistry (lines 320-364) -----------------------------------

void NodePortRegistry::register_port(long long port, const std::string& owned_worker_group_id) {
    // self._port_registry[port] = owned_worker_group_id (line 328)
    port_registry_[port] = owned_worker_group_id;
    // self._worker_group_to_ports[owned_worker_group_id].add(port) (lines 329-331)
    worker_group_to_ports_[owned_worker_group_id].insert(port);
}

void NodePortRegistry::clear_port(const std::string& owned_worker_group_id) {
    // ports_to_remove = self._worker_group_to_ports.pop(owned_worker_group_id) (line 336)
    const std::map<std::string, std::set<long long>>::iterator it = worker_group_to_ports_.find(owned_worker_group_id);
    if (it == worker_group_to_ports_.end()) {
        return;
    }
    // for port in ports_to_remove: self._port_registry.pop(port, None) (lines 337-338)
    for (long long port : it->second) {
        port_registry_.erase(port);
    }
    worker_group_to_ports_.erase(it);
}

std::set<long long> NodePortRegistry::get_used_ports() const {
    // set(self._port_registry.keys()) (line 342)
    std::set<long long> out;
    for (const std::pair<const long long, std::string>& entry : port_registry_) {
        out.insert(entry.first);
    }
    return out;
}

void ClusterPortRegistry::register_port(const std::string& node_id, const std::string& owned_worker_group_id,
                                        long long port) {
    // self._port_registry[node_id].register_port(port, owned_worker_group_id) (line 354); defaultdict creates the entry
    port_registry_[node_id].register_port(port, owned_worker_group_id);
}

void ClusterPortRegistry::clear_port(const std::string& node_id, const std::string& owned_worker_group_id) {
    // if node_id in self._port_registry: ... clear_port (lines 357-358)
    const std::map<std::string, NodePortRegistry>::iterator it = port_registry_.find(node_id);
    if (it != port_registry_.end()) {
        it->second.clear_port(owned_worker_group_id);
    }
}

std::set<long long> ClusterPortRegistry::get_used_ports_for_node(const std::string& node_id) const {
    // if node_id in self._port_registry: return ...get_used_ports() (lines 362-364); else set()
    const std::map<std::string, NodePortRegistry>::const_iterator it = port_registry_.find(node_id);
    if (it == port_registry_.end()) {
        return std::set<long long>();
    }
    return it->second.get_used_ports();
}

// ---- is_significant_job_failure (lines 242-289) -------------------------------------------------

bool is_significant_job_failure(long long total_attempts, long long failed_attempts, double failure_threshold,
                                double confidence_level) {
    // Input validation (lines 274-281)
    if (total_attempts <= 0 || failed_attempts < 0) {
        throw std::invalid_argument("Attempt counts must be non-negative, and total attempts must be positive.");
    }
    if (failed_attempts > total_attempts) {
        throw std::invalid_argument("Failed attempts cannot exceed total attempts.");
    }
    if (!(0 < failure_threshold && failure_threshold < 1)) {
        throw std::invalid_argument("Failure threshold must be between 0 and 1.");
    }
    if (!(0 < confidence_level && confidence_level < 1)) {
        throw std::invalid_argument("Confidence level must be between 0 and 1.");
    }
    // p_value = 1 - binom_cdf(failed_attempts - 1, total_attempts, failure_threshold) (line 284)
    const double p_value = 1 - binom_cdf(failed_attempts - 1, total_attempts, failure_threshold);
    // is_significant = float(p_value) < (1 - confidence_level) (line 287)
    const bool is_significant = p_value < (1 - confidence_level);
    // is_above_rate = (failed_attempts / total_attempts) > failure_threshold (line 288)
    const bool is_above_rate = (static_cast<double>(failed_attempts) / static_cast<double>(total_attempts)) > failure_threshold;
    return is_above_rate && is_significant;
}

// ---- ActorPool (lines 394-1494) -----------------------------------------------------------------

ActorPool::ActorPool(std::string pool_name, std::size_t slot_count, std::size_t stage_batch_size, PoolParams params,
                     ActorRuntime& runtime, Clock clock)
    : name_(std::move(pool_name)),
      slots_per_actor_(slot_count),
      stage_batch_size_(stage_batch_size),
      params_(params),
      runtime_(runtime),
      clock_(clock ? std::move(clock) : Clock(wall_clock_seconds)),
      num_null_tasks_(0),
      num_completed_tasks_(0),
      num_dynamically_spawned_tasks_(0),
      num_actors_tried_to_start_(0),
      num_actors_failed_to_start_(0),
      created_actor_count_(0),
      last_actor_restart_time_(0.0),
      worker_group_observer_(nullptr),
      cluster_port_registry_(std::make_shared<ClusterPortRegistry>()) {
    // self._last_actor_restart_time = time.time() (line 497)
    last_actor_restart_time_ = now();
}

void ActorPool::set_cluster_port_registry(std::shared_ptr<ClusterPortRegistry> registry) {
    // upstream always has a registry (the constructor argument, line 446)
    if (!registry) {
        throw std::invalid_argument("cluster port registry must not be null");
    }
    cluster_port_registry_ = std::move(registry);
}

std::size_t ActorPool::num_used_slots() const {
    // sum([x.num_used_slots for x in self._ready_actors.values()], 0) (lines 543-544)
    std::size_t total = 0;
    for (const ReadyActor& actor : ready_actors_) {
        total += actor.num_used_slots();
    }
    return total;
}

std::size_t ActorPool::num_empty_slots() const {
    // lines 547-548
    std::size_t total = 0;
    for (const ReadyActor& actor : ready_actors_) {
        total += actor.num_empty_slots();
    }
    return total;
}

bool ActorPool::has_work_or_completed() const {
    // bool(self._task_queue) or self.num_used_slots > 0 or bool(self._completed_tasks) (lines 555-556)
    return !task_queue_.empty() || num_used_slots() > 0 || !completed_tasks_.empty();
}

std::size_t ActorPool::num_running_actors() const {
    // sum([1 for x in self._ready_actors.values() if x.is_running]) (lines 572-573)
    std::size_t total = 0;
    for (const ReadyActor& actor : ready_actors_) {
        if (actor.is_running()) {
            ++total;
        }
    }
    return total;
}

std::size_t ActorPool::num_idle_actors() const {
    // len(self._ready_actors) - self.num_running_actors (lines 576-577)
    return ready_actors_.size() - num_running_actors();
}

std::size_t ActorPool::num_pending_actors() const {
    // len(self._pending_actors) + len(self._pending_node_actors)
    //     + sum(len(v) for v in self._actors_waiting_for_node_setup.values()) (lines 563-569)
    std::size_t total = pending_actors_.size() + pending_node_actors_.size();
    for (const auto& entry : actors_waiting_for_node_setup_) {
        total += entry.second.size();
    }
    return total;
}

std::size_t ActorPool::num_actors() const {
    // self.num_ready_actors + self.num_pending_actors (lines 579-582)
    return ready_actors_.size() + num_pending_actors();
}

bool ActorPool::pop_completed_task(Task* out) {
    if (completed_tasks_.empty()) {
        return false;
    }
    *out = completed_tasks_.front();
    completed_tasks_.pop_front();
    return true;
}

void ActorPool::set_num_slots_per_actor(std::size_t target) {
    // lines 633-636
    if (target < slots_per_actor_) {
        throw std::runtime_error("Lowering slots per actor is not supported yet.");
    }
    slots_per_actor_ = target;
}

void ActorPool::maybe_increase_slots_per_actor(std::size_t target) {
    // lines 638-641
    if (target < slots_per_actor_) {
        return;
    }
    slots_per_actor_ = target;
}

void ActorPool::add_task(const Task& task) {
    // self._task_queue.append(task) (lines 643-644)
    task_queue_.push_back(task);
}

bool ActorPool::has_free_slots() const {
    // self.num_empty_slots >= 0 (lines 646-647). Both counts are unsigned here, and the subtraction
    // that produces num_empty_slots never goes below zero, so the result is always true, as upstream.
    return static_cast<long long>(num_empty_slots()) >= 0;
}

void ActorPool::add_actor_to_delete(const std::string& worker_group_id) {
    // self._worker_groups_to_delete.append(worker) (lines 627-628)
    worker_groups_to_delete_.push_back(worker_group_id);
}

void ActorPool::clear_task_result_metadatas() {
    // self._task_result_metadatas after pop_all_deque_elements (streaming.py line 684)
    task_result_metadatas_.clear();
}

void ActorPool::add_actor_to_create(const WorkerGroupSpec& spec) {
    // self._worker_groups_to_create.append(worker) (lines 630-631)
    worker_groups_to_create_.push_back(spec);
}

void ActorPool::add_worker_group(const WorkerGroupSpec& spec) {
    if (params_.is_spmd) {
        add_spmd_worker_group(spec);
        return;
    }
    // _add_worker_group (lines 779-805), non-SPMD.
    if (spec.actors.empty()) {
        throw std::invalid_argument("worker group has no actors");
    }
    if (find_worker_group(spec.id) != nullptr) {
        throw std::invalid_argument("worker group already exists: " + spec.id);
    }
    // self._allocator.add_worker(worker) (line 787), before the actors are created
    if (worker_group_observer_ != nullptr) {
        worker_group_observer_->on_worker_group_added(spec);
    }
    // assert len(worker.allocations) == 1 (line 803)
    if (spec.allocation_nodes.size() != 1) {
        throw std::logic_error("Non-SPMD actors should only have one allocation");
    }
    WorkerGroupSpec created = spec;
    const std::string node = created.allocation_nodes.front();
    if (!created.allocation_gpu_indices.empty() &&
        created.allocation_gpu_indices.size() != created.allocation_nodes.size()) {
        throw std::logic_error("allocation_gpu_indices must have one entry per allocation node");
    }
    const std::vector<std::size_t> gpu_indices =
        created.allocation_gpu_indices.empty() ? std::vector<std::size_t>() : created.allocation_gpu_indices.front();
    for (ActorSpec& actor : created.actors) {
        // _create_actor_for_worker_group(worker_group, worker.allocations[0], None, None) (line 804). The
        // actor is placed on the allocation's node (line 731) and gets the allocation's GPUs (line 700).
        actor.node = node;
        actor.gpu_indices = gpu_indices;
        create_actor_for_worker_group(created.id, &actor);
    }
    // self._worker_groups[worker_group.worker_group.id] = worker_group (line 805)
    worker_groups_.emplace_back(created, WorkerGroupState::kWaitingForSetup);
}

NcclRendevousParams ActorPool::find_rendezvous_params_for_worker_group(const WorkerGroupSpec& spec) {
    // _find_rendevous_params_for_worker_group (lines 747-777). node_id = worker.allocations[0].node (line 766).
    if (spec.allocation_nodes.empty()) {
        throw std::logic_error("list index out of range");  // IndexError upstream (line 766)
    }
    const std::string node_id = spec.allocation_nodes.front();
    // already_used_ports_for_this_node (lines 767-768)
    const std::set<long long> already_used = cluster_port_registry_->get_used_ports_for_node(node_id);
    // ray.get(_get_rendevous_params_for_node.remote(node_id, already_used)) (lines 769-775)
    const NcclRendevousParams params = runtime_.pick_rendezvous(node_id, already_used);
    // self._cluster_port_registry.register_port(node_id, worker.id, rendevous_params.master_port) (line 776)
    cluster_port_registry_->register_port(node_id, spec.id, params.master_port);
    return params;
}

void ActorPool::add_spmd_worker_group(const WorkerGroupSpec& spec) {
    // _add_worker_group (lines 779-805), SPMD. The pool's own checks first (see add_worker_group).
    if (!spec.actors.empty()) {
        throw std::invalid_argument("SPMD worker group takes its allocations, not actors");
    }
    if (find_worker_group(spec.id) != nullptr) {
        throw std::invalid_argument("worker group already exists: " + spec.id);
    }
    if (!spec.allocation_gpu_indices.empty() && spec.allocation_gpu_indices.size() != spec.allocation_nodes.size()) {
        throw std::logic_error("allocation_gpu_indices must have one entry per allocation node");
    }
    // rendevous_params = self._find_rendevous_params_for_worker_group(worker) (lines 780-781)
    const NcclRendevousParams rendezvous = find_rendezvous_params_for_worker_group(spec);
    // self._allocator.add_worker(worker) (line 787), before the actors are created
    if (worker_group_observer_ != nullptr) {
        worker_group_observer_->on_worker_group_added(spec);
    }
    // splits = worker.split_allocation_per_gpu() (line 790): one (allocation, GPU) per GPU, allocations in order
    // (WorkerGroup::split_allocation_per_gpu, scheduling/resources.cc). The index of a split is its rank and the
    // number of splits is the world size (lines 791-800).
    struct Split {
        std::string node;
        std::size_t gpu_index;
    };
    std::vector<Split> splits;
    if (!spec.allocation_gpu_indices.empty()) {  // no GPU placement: no splits, as upstream's split of no GPUs
        for (std::size_t i = 0; i < spec.allocation_nodes.size(); ++i) {
            for (std::size_t gpu : spec.allocation_gpu_indices[i]) {
                Split split;
                split.node = spec.allocation_nodes[i];
                split.gpu_index = gpu;
                splits.push_back(split);
            }
        }
    }
    WorkerGroupSpec created;
    created.id = spec.id;
    created.allocation_nodes = spec.allocation_nodes;
    created.allocation_gpu_indices = spec.allocation_gpu_indices;
    const long long world_size = static_cast<long long>(splits.size());
    for (std::size_t idx = 0; idx < splits.size(); ++idx) {
        ActorSpec actor;
        actor.node = splits[idx].node;
        actor.gpu_indices = std::vector<std::size_t>(1, splits[idx].gpu_index);
        actor.has_rank = true;
        actor.rank = static_cast<long long>(idx);
        actor.world_size = world_size;
        actor.has_rendezvous = true;
        actor.rendezvous = rendezvous;
        // _create_actor_for_worker_group(worker_group, allocation, idx, len(splits)) (line 800)
        create_actor_for_worker_group(created.id, &actor);
        created.actors.push_back(actor);
    }
    // self._worker_groups[worker_group.worker_group.id] = worker_group (line 805)
    worker_groups_.emplace_back(created, WorkerGroupState::kWaitingForSetup);
}

void ActorPool::create_actor_for_worker_group(const std::string& worker_group_id, ActorSpec* actor) {
    // _create_actor_for_worker_group (lines 659-740): the actor id (_make_actor_id, lines 742-745), the environment
    // (lines 672-707), the StageWorker actor on the node (lines 716-727), then the state for the node's setup
    // (lines 730-740).
    if (actor->worker_id.empty()) {
        actor->worker_id = make_actor_id();
    }
    std::map<std::string, std::string> env_vars;
    if (params_.is_spmd) {
        // metadata.local_rank = allocation_public.gpus[0].index (line 686). Upstream's IndexError for no GPU.
        if (actor->gpu_indices.empty()) {
            throw std::logic_error("list index out of range");
        }
        actor->local_rank = static_cast<long long>(actor->gpu_indices.front());
        // metadata.rank = index; metadata.world_size = world_size; metadata.rendevous_params (lines 687-690).
        if (!actor->has_rank || !actor->has_rendezvous) {
            throw std::logic_error("SPMD actor needs a rank and a rendezvous");  // AssertionError/AttributeError
        }
        actor->is_primary = actor->rank == 0;  // line 1283: rank 0 is the primary
        // if len(allocation.gpus) != 1: raise RuntimeError (lines 691-694)
        if (actor->gpu_indices.size() != 1) {
            throw std::runtime_error("SPMD actor pool should have exactly one GPU allocation per actor, but got " +
                                     std::to_string(actor->gpu_indices.size()) + " GPU allocations");
        }
    }
    // CUDA_VISIBLE_DEVICES (lines 672-703): should_set_cuda_visible_devices = modify and not spmd (line 673). It is the
    // allocation's GPU indices, sorted and deduplicated, comma-separated (lines 700-703); an actor with no GPU gets "".
    // The SPMD stages leave CUDA_VISIBLE_DEVICES alone (line 698). The stage's runtime_env env_vars override these
    // (line 705), which RayActorRuntime applies when it builds the actor's runtime env.
    if (params_.modify_cuda_visible_devices_env_var && !params_.is_spmd) {
        const std::set<std::size_t> indices(actor->gpu_indices.begin(), actor->gpu_indices.end());
        std::string visible;
        for (const std::size_t index : indices) {
            if (!visible.empty()) {
                visible += ",";
            }
            visible += std::to_string(index);
        }
        env_vars["CUDA_VISIBLE_DEVICES"] = visible;
    }
    if (params_.is_spmd) {
        // env_vars.update(metadata.distributed_execution_params.to_env_var_dict()) (lines 704-707)
        pipelines::private_::DistributedExecutionParams distributed;
        distributed.rank = actor->rank;
        distributed.world_size = actor->world_size;
        distributed.local_rank = actor->local_rank;
        distributed.master_addr = actor->rendezvous.master_addr;
        distributed.master_port = actor->rendezvous.master_port;
        for (const std::pair<std::string, std::string>& entry :
             pipelines::private_::distributed_execution_params_to_env(distributed)) {
            env_vars[entry.first] = entry.second;
        }
    }
    const ActorHandle handle = runtime_.create_actor_with_env(actor->worker_id, actor->node, env_vars);
    PendingActor pending;
    pending.spec = *actor;
    pending.worker_group_id = worker_group_id;
    pending.handle = handle;
    const std::string node = actor->node;
    if (nodes_with_completed_setups_.count(node) != 0) {
        // Node setup already done, proceed directly to individual setup (lines 732-734).
        add_pending_actor(pending);
    } else if (has_pending_node_actor(node)) {
        // Node setup in progress, add to waiting list (lines 735-737).
        add_actor_to_waiting_list(pending);
    } else {
        // No setup started for this node, designate this actor for node setup (lines 738-740).
        add_node_setup_actor(pending);
    }
}

std::string ActorPool::make_actor_id() {
    // _make_actor_id (lines 742-745): the pool name and a running count.
    ++created_actor_count_;
    return name_ + "-" + std::to_string(created_actor_count_);
}

void ActorPool::add_actor_to_waiting_list(const PendingActor& actor) {
    // self._actors_waiting_for_node_setup[node].append(...) (lines 807-814). The defaultdict creates the key on
    // its first append, so the key goes at the end of the order.
    const std::string node = actor.spec.node;
    for (auto& entry : actors_waiting_for_node_setup_) {
        if (entry.first == node) {
            entry.second.push_back(actor);
            return;
        }
    }
    actors_waiting_for_node_setup_.emplace_back(node, std::vector<PendingActor>(1, actor));
}

void ActorPool::add_node_setup_actor(PendingActor actor) {
    // Ask Ray to call "setup_on_node" on the actor and keep a reference to this call (lines 818-819).
    actor.setup_call_ref = runtime_.setup_on_node(actor.handle);
    // self._pending_node_actors[node] = _PendingNodeActor(...) (lines 820-824). Assigning an existing key keeps
    // its position, as OrderedDict does.
    const std::string node = actor.spec.node;
    for (auto& entry : pending_node_actors_) {
        if (entry.first == node) {
            entry.second = actor;
            return;
        }
    }
    pending_node_actors_.emplace_back(node, actor);
}

void ActorPool::add_pending_actor(PendingActor actor) {
    // Ask Ray to call "setup" on the actor and keep a reference to this call (lines 828-829).
    actor.setup_call_ref = runtime_.setup(actor.handle);
    // self._pending_actors[worker_id] = _PendingActor(...) (lines 830-834).
    bool replaced = false;
    for (PendingActor& entry : pending_actors_) {
        if (entry.spec.worker_id == actor.spec.worker_id) {
            entry = actor;
            replaced = true;
            break;
        }
    }
    if (!replaced) {
        pending_actors_.push_back(actor);
    }
    ++num_actors_tried_to_start_;  // line 835
}

void ActorPool::move_pending_actor_to_ready_or_handle_failure(const std::string& actor_id) {
    // actor = self._pending_actors.pop(actor_id) (line 839)
    std::size_t index = pending_actors_.size();
    for (std::size_t i = 0; i < pending_actors_.size(); ++i) {
        if (pending_actors_[i].spec.worker_id == actor_id) {
            index = i;
            break;
        }
    }
    if (index == pending_actors_.size()) {
        throw std::logic_error("pending actor is missing: " + actor_id);  // KeyError upstream
    }
    const PendingActor actor = pending_actors_[index];
    pending_actors_.erase(pending_actors_.begin() + static_cast<std::ptrdiff_t>(index));

    // ray.get(actor.setup_call_ref) (line 842)
    bool setup_failed = false;
    std::string failure;
    try {
        runtime_.get_setup(actor.setup_call_ref);
    } catch (const std::exception& error) {
        setup_failed = true;
        failure = error.what();
    }
    if (setup_failed) {
        // lines 843-865
        ++num_actors_failed_to_start_;                           // line 844
        delete_worker_group(actor.worker_group_id);              // line 845
        // max_setup_failure_percentage is None: fail the pipeline immediately (lines 848-849)
        if (!params_.has_max_setup_failure_percentage) {
            throw std::runtime_error("Actor " + actor_id + " failed during setup: " + failure);
        }
        // Otherwise the failure rate decides (lines 851-865)
        const double threshold = params_.max_setup_failure_percentage / 100.0;
        if (is_significant_job_failure(num_actors_tried_to_start_, num_actors_failed_to_start_, threshold)) {
            throw std::runtime_error("Actor setup failed significantly for stage " + name_ + ".");
        }
        // "Ignoring actor setup failure for ..." (lines 862-865)
        return;
    }
    // Setup successful, move to ready state (lines 866-881).
    const double start_time = now();                                  // line 872
    const double idle_time = now();                                   // line 879
    ReadyActor new_actor(actor.spec, actor.worker_group_id, slots_per_actor_, start_time, idle_time);  // lines 869-876
    const WorkerGroup* group = find_worker_group(actor.worker_group_id);
    if (group == nullptr) {
        throw std::logic_error("worker group is missing: " + actor.worker_group_id);  // KeyError upstream
    }
    if (group->state() != WorkerGroupState::kWaitingForSetup) {  // assert (line 877)
        throw std::logic_error("worker group is not waiting for setup: " + actor.worker_group_id);
    }
    // self._ready_actors[worker_id] = new_actor (line 880)
    ready_actors_.push_back(new_actor);
    move_worker_group_to_ready_if_all_actors_ready(actor.worker_group_id);  // line 881
}

void ActorPool::move_worker_group_to_ready_if_all_actors_ready(const std::string& worker_group_id) {
    // lines 883-896
    WorkerGroup* group = find_worker_group(worker_group_id);
    if (group == nullptr) {
        throw std::logic_error("worker group is missing: " + worker_group_id);
    }
    if (group->state() != WorkerGroupState::kWaitingForSetup) {  // assert (lines 885-887)
        throw std::logic_error("Worker group is not waiting for setup");
    }
    // Ensure we have actors to check (prevent race conditions), line 891.
    if (group->actors().empty()) {
        throw std::logic_error("Worker group " + worker_group_id + " has no actors, cannot transition to ready");
    }
    // Check that all the actors are in the ready state (line 894).
    bool all_ready = true;
    for (const ActorSpec& actor : group->actors()) {
        if (find_ready_actor(actor.worker_id) == nullptr) {
            all_ready = false;
            break;
        }
    }
    if (all_ready) {
        group->set_state(WorkerGroupState::kReady);  // line 896
    }
}

void ActorPool::move_pending_actors_to_ready() {
    // lines 898-919
    if (pending_actors_.empty()) {
        return;
    }
    // setup_refs and actor_ids, in the order of the pending actors (lines 904-905).
    std::vector<ObjectHandle> setup_refs;
    std::vector<std::string> actor_ids;
    for (const PendingActor& actor : pending_actors_) {
        setup_refs.push_back(actor.setup_call_ref);
        actor_ids.push_back(actor.spec.worker_id);
    }
    // ray.wait(setup_refs, num_returns=len(setup_refs), timeout=0, fetch_local=False) (line 908)
    const std::vector<ObjectHandle> ready_refs = runtime_.wait_ready(setup_refs);
    if (ready_refs.empty()) {
        return;
    }
    for (ObjectHandle ready_ref : ready_refs) {
        // ref_to_id_map.get(ready_ref) (lines 914-917)
        std::string actor_id;
        bool found = false;
        for (std::size_t i = 0; i < setup_refs.size(); ++i) {
            if (setup_refs[i] == ready_ref) {
                actor_id = actor_ids[i];
                found = true;
                break;
            }
        }
        // Check if still pending (might have been deleted), line 918.
        if (found && !actor_id.empty()) {
            bool still_pending = false;
            for (const PendingActor& actor : pending_actors_) {
                if (actor.spec.worker_id == actor_id) {
                    still_pending = true;
                    break;
                }
            }
            if (still_pending) {
                move_pending_actor_to_ready_or_handle_failure(actor_id);
            }
        }
    }
}

void ActorPool::move_pending_node_actor_to_pending(const std::string& node_id) {
    // node_setup_actor = self._pending_node_actors.pop(node_id) (line 923)
    std::size_t index = pending_node_actors_.size();
    for (std::size_t i = 0; i < pending_node_actors_.size(); ++i) {
        if (pending_node_actors_[i].first == node_id) {
            index = i;
            break;
        }
    }
    if (index == pending_node_actors_.size()) {
        throw std::logic_error("pending node actor is missing: " + node_id);  // KeyError upstream
    }
    const PendingActor node_setup_actor = pending_node_actors_[index].second;
    pending_node_actors_.erase(pending_node_actors_.begin() + static_cast<std::ptrdiff_t>(index));
    try {
        // Block until node setup completes or fails (line 926)
        runtime_.get_setup(node_setup_actor.setup_call_ref);
        // self._nodes_with_completed_setups.add(node_id) (line 928)
        nodes_with_completed_setups_.insert(node_id);
        // Move the node setup actor itself to pending (individual setup) (line 931)
        add_pending_actor(node_setup_actor);
        // Move all waiting actors for this node to pending (lines 934-937). pop(node_id, []) removes the key.
        std::vector<PendingActor> waiting;
        for (std::size_t i = 0; i < actors_waiting_for_node_setup_.size(); ++i) {
            if (actors_waiting_for_node_setup_[i].first == node_id) {
                waiting = actors_waiting_for_node_setup_[i].second;
                actors_waiting_for_node_setup_.erase(actors_waiting_for_node_setup_.begin() +
                                                     static_cast<std::ptrdiff_t>(i));
                break;
            }
        }
        for (const PendingActor& waiting_actor : waiting) {
            add_pending_actor(waiting_actor);
        }
    } catch (const std::exception&) {
        // lines 939-959: the node setup actor's group is deleted, then the failure is raised. The waiting
        // actors stay in their list (the upstream TODO on retries, lines 944-958).
        delete_worker_group(node_setup_actor.worker_group_id);
        throw std::runtime_error("Node setup failed for stage " + name_ + " on node " + node_id + ".");
    }
}

void ActorPool::check_pending_node_setup_actors() {
    // lines 961-979
    if (pending_node_actors_.empty()) {
        return;
    }
    std::vector<ObjectHandle> node_setup_refs;
    std::vector<std::string> node_ids;
    for (const auto& entry : pending_node_actors_) {
        node_setup_refs.push_back(entry.second.setup_call_ref);
        node_ids.push_back(entry.first);
    }
    // ray.wait(node_setup_refs, num_returns=len, timeout=0, fetch_local=False) (line 969)
    const std::vector<ObjectHandle> ready_refs = runtime_.wait_ready(node_setup_refs);
    if (ready_refs.empty()) {
        return;
    }
    for (ObjectHandle ready_ref : ready_refs) {
        // ref_to_node_id_map.get(ready_ref) (lines 974-977)
        std::string node_id;
        bool found = false;
        for (std::size_t i = 0; i < node_setup_refs.size(); ++i) {
            if (node_setup_refs[i] == ready_ref) {
                node_id = node_ids[i];
                found = true;
                break;
            }
        }
        // Check if still pending node setup, line 978.
        if (found && has_pending_node_actor(node_id)) {
            move_pending_node_actor_to_pending(node_id);
        }
    }
}

void ActorPool::maybe_restart_long_running_actor() {
    // lines 981-1023. Disabled for SPMD pools (lines 987-989), and when worker_max_lifetime_m is 0 (lines 990-991).
    if (params_.is_spmd) {
        return;
    }
    if (params_.worker_max_lifetime_m == 0) {
        return;
    }
    // avoid restarting too many actors in one pool at once (lines 993-996)
    const double time_from_last_restart_m = (now() - last_actor_restart_time_) / 60;
    if (time_from_last_restart_m < static_cast<double>(params_.worker_restart_interval_m)) {
        return;
    }
    // now find the longest-running actor (lines 997-1017)
    const double lifetime_m = static_cast<double>(params_.worker_max_lifetime_m);
    double max_running_time_m = 0;
    bool found = false;
    std::string group_to_restart;
    for (const ReadyActor& actor : ready_actors_) {
        // whether the actor has been running too long (lines 1003-1005)
        const double running_time_m = (now() - actor.start_time()) / 60;
        if (running_time_m <= lifetime_m) {
            continue;
        }
        // whether the actor has a task that has been running too long (lines 1007-1012)
        if (actor.num_used_slots() > 0) {
            double oldest_task_scheduled_time = std::numeric_limits<double>::infinity();
            for (std::size_t index : actor.used_slot_indices()) {
                oldest_task_scheduled_time = std::min(oldest_task_scheduled_time,
                                                      actor.slot(index).get_task().scheduled_time);
            }
            const double oldest_task_running_time_m = (now() - oldest_task_scheduled_time) / 60;
            if (oldest_task_running_time_m >= lifetime_m * 0.6) {
                // we better let it finish, otherwise this will be a live-lock
                continue;
            }
        }
        if (running_time_m > max_running_time_m) {
            max_running_time_m = running_time_m;  // line 1015
            found = true;
            group_to_restart = actor.worker_group_id();
        }
    }
    // restart the actor if we found one (lines 1019-1023)
    if (found) {
        WorkerGroupSpec deleted = delete_worker_group(group_to_restart);
        // _add_worker_group(deleted_worker_group) creates the actors again with new ids (upstream
        // _make_actor_id), so the old ids are cleared.
        for (ActorSpec& actor : deleted.actors) {
            actor.worker_id.clear();
        }
        add_worker_group(deleted);
        last_actor_restart_time_ = now();
    }
}

std::vector<std::string> ActorPool::find_worker_groups_with_free_slots() const {
    // lines 1025-1042
    std::vector<std::string> out;
    for (const WorkerGroup& group : worker_groups_) {
        if (group.state() != WorkerGroupState::kReady) {
            continue;
        }
        // Check if ALL actors in the group have free slots.
        bool all_have_free_slots = true;
        for (const ActorSpec& actor : group.actors()) {
            const ReadyActor* ready = find_ready_actor(actor.worker_id);
            if (ready == nullptr) {
                // Upstream indexes self._ready_actors[actor_id], which raises KeyError here.
                throw std::logic_error("ready actor is missing: " + actor.worker_id);
            }
            if (ready->num_empty_slots() <= 0) {
                all_have_free_slots = false;
                break;
            }
        }
        if (all_have_free_slots) {
            out.push_back(group.id());
        }
    }
    return out;
}

bool ActorPool::pick_worker_group_for_task(const Task& task, std::string* worker_group_id) const {
    // lines 1044-1093
    const std::vector<std::string> candidates = find_worker_groups_with_free_slots();
    if (candidates.empty()) {
        return false;
    }
    // penalty_key (lines 1062-1076): (requires_remote_fetch, busyness), lower is better.
    const WorkerGroup* best = nullptr;
    std::pair<bool, std::size_t> best_key(true, 0);
    for (const std::string& candidate_id : candidates) {
        const WorkerGroup* group = find_worker_group(candidate_id);
        const bool is_local = group->has_node_id() && !task.origin_node_id.is_none() &&
                              group->node_id() == task.origin_node_id.name();
        const bool requires_remote_fetch = !is_local;
        std::size_t busyness = 0;
        for (const ActorSpec& actor : group->actors()) {
            const ReadyActor* ready = find_ready_actor(actor.worker_id);
            if (ready == nullptr) {
                throw std::logic_error("ready actor is missing: " + actor.worker_id);
            }
            busyness += ready->num_used_slots();
        }
        const std::pair<bool, std::size_t> key(requires_remote_fetch, busyness);
        // min() keeps the first minimum, and the candidates are in worker group insertion order.
        if (best == nullptr || key < best_key) {
            best = group;
            best_key = key;
        }
    }
    *worker_group_id = best->id();
    return true;
}

void ActorPool::maybe_resize_num_slots_per_actor() {
    // lines 1095-1100
    for (ReadyActor& actor : ready_actors_) {
        actor.maybe_resize_num_slots_per_actor(slots_per_actor_);
    }
}

WorkerGroupSpec ActorPool::delete_worker_group(const std::string& worker_group_id) {
    // _delete_worker_group (lines 1102-1114). The allocator call is reported to the observer (line 1108).
    WorkerGroup* group = find_worker_group(worker_group_id);
    if (group == nullptr) {
        throw std::invalid_argument("unknown worker group: " + worker_group_id);
    }
    // self._worker_groups.pop(worker_group_id) (line 1104)
    const WorkerGroupSpec spec = group->spec();
    const std::string primary_node = group->has_primary_node_id() ? group->primary_node_id() : std::string();
    for (std::size_t i = 0; i < worker_groups_.size(); ++i) {
        if (worker_groups_[i].id() == worker_group_id) {
            worker_groups_.erase(worker_groups_.begin() + static_cast<std::ptrdiff_t>(i));
            break;
        }
    }
    // self._allocator.remove_worker(worker_group.worker_group.id) (line 1108)
    if (worker_group_observer_ != nullptr) {
        worker_group_observer_->on_worker_group_removed(worker_group_id);
    }
    // SPMD: self._cluster_port_registry.clear_port(worker_group.primary_node_id, worker_group_id) (lines 1109-1110)
    if (params_.is_spmd) {
        cluster_port_registry_->clear_port(primary_node, worker_group_id);
    }
    // for actor_id in worker_group.actors: self._delete_actor(actor_id) (lines 1112-1113)
    for (const ActorSpec& actor : spec.actors) {
        delete_actor(actor.worker_id);
    }
    return spec;
}

void ActorPool::delete_actor(const std::string& worker_id) {
    // _delete_actor (lines 1116-1127): the first state that holds the actor wins. An actor in no state is
    // upstream's warning, which the port does not log.
    const bool deleted = try_delete_pending_actor(worker_id) || try_delete_ready_actor(worker_id) ||
                         try_delete_node_setup_actor(worker_id) || try_delete_waiting_for_node_setup_actor(worker_id);
    (void)deleted;
}

bool ActorPool::try_delete_pending_actor(const std::string& worker_id) {
    // _try_delete_pending_actor (lines 1129-1138)
    for (std::size_t i = 0; i < pending_actors_.size(); ++i) {
        if (pending_actors_[i].spec.worker_id == worker_id) {
            pending_actors_.erase(pending_actors_.begin() + static_cast<std::ptrdiff_t>(i));
            // actor.kill() (line 1134)
            runtime_.kill(worker_id);
            return true;
        }
    }
    return false;
}

bool ActorPool::try_delete_ready_actor(const std::string& worker_id) {
    // _try_delete_ready_actor (lines 1140-1155)
    for (std::size_t i = 0; i < ready_actors_.size(); ++i) {
        if (ready_actors_[i].worker_id() != worker_id) {
            continue;
        }
        const ReadyActor actor = ready_actors_[i];
        ready_actors_.erase(ready_actors_.begin() + static_cast<std::ptrdiff_t>(i));
        // Return any tasks assigned to this actor back to the main queue, in slot order (lines 1146-1150).
        for (std::size_t index : actor.used_slot_indices()) {
            task_queue_.push_front(actor.slot(index).get_task().task);
        }
        runtime_.kill(worker_id);  // actor.kill() (line 1153)
        return true;
    }
    return false;
}

bool ActorPool::try_delete_node_setup_actor(const std::string& worker_id) {
    // _try_delete_node_setup_actor (lines 1157-1188)
    std::size_t index = pending_node_actors_.size();
    for (std::size_t i = 0; i < pending_node_actors_.size(); ++i) {
        if (pending_node_actors_[i].second.spec.worker_id == worker_id) {
            index = i;
            break;
        }
    }
    if (index == pending_node_actors_.size()) {
        return false;
    }
    const std::string node_id = pending_node_actors_[index].first;
    // actor_to_remove_node.kill() (line 1169)
    runtime_.kill(worker_id);
    // self._pending_node_actors.pop(node_id_to_remove) (line 1171)
    pending_node_actors_.erase(pending_node_actors_.begin() + static_cast<std::ptrdiff_t>(index));
    // If other actors were waiting for this node setup, promote the next one (lines 1173-1186).
    for (std::size_t i = 0; i < actors_waiting_for_node_setup_.size(); ++i) {
        if (actors_waiting_for_node_setup_[i].first != node_id) {
            continue;
        }
        std::vector<PendingActor>& waiting_list = actors_waiting_for_node_setup_[i].second;
        if (waiting_list.empty()) {
            break;
        }
        const PendingActor next_actor = waiting_list.front();
        waiting_list.erase(waiting_list.begin());
        // _add_node_setup_actor(next_actor.actor_ref, next_actor.metadata) (line 1180). It only touches the pending
        // node actors, so the reference to waiting_list stays valid for the update below.
        add_node_setup_actor(next_actor);
        // An empty list drops its key; otherwise the list stays in place (lines 1182-1185).
        if (waiting_list.empty()) {
            actors_waiting_for_node_setup_.erase(actors_waiting_for_node_setup_.begin() +
                                                 static_cast<std::ptrdiff_t>(i));
        }
        break;
    }
    return true;
}

bool ActorPool::try_delete_waiting_for_node_setup_actor(const std::string& worker_id) {
    // _try_delete_waiting_for_node_setup_actor (lines 1190-1216)
    for (std::size_t key = 0; key < actors_waiting_for_node_setup_.size(); ++key) {
        std::vector<PendingActor>& waiting_list = actors_waiting_for_node_setup_[key].second;
        for (std::size_t i = 0; i < waiting_list.size(); ++i) {
            if (waiting_list[i].spec.worker_id != worker_id) {
                continue;
            }
            // waiting_actor.kill() (line 1198), then remove it from the list (line 1208).
            runtime_.kill(worker_id);
            waiting_list.erase(waiting_list.begin() + static_cast<std::ptrdiff_t>(i));
            // If the list becomes empty, remove the node entry entirely (lines 1210-1214).
            if (waiting_list.empty()) {
                actors_waiting_for_node_setup_.erase(actors_waiting_for_node_setup_.begin() +
                                                     static_cast<std::ptrdiff_t>(key));
            }
            return true;
        }
    }
    return false;
}

void ActorPool::delete_worker_groups() {
    // lines 1218-1221: deque.pop() takes from the right, so the last queued deletion runs first.
    while (!worker_groups_to_delete_.empty()) {
        const std::string worker_group_id = worker_groups_to_delete_.back();
        worker_groups_to_delete_.pop_back();
        delete_worker_group(worker_group_id);
    }
}

void ActorPool::adjust_actors() {
    // _adjust_actors (lines 1223-1231)
    delete_worker_groups();
    // while self._worker_groups_to_create: pop() from the right, as above.
    while (!worker_groups_to_create_.empty()) {
        const WorkerGroupSpec spec = worker_groups_to_create_.back();
        worker_groups_to_create_.pop_back();
        add_worker_group(spec);
    }
}

void ActorPool::schedule_task_on_worker_group(const std::string& worker_group_id) {
    // lines 1233-1239
    if (task_queue_.empty()) {
        // upstream's deque.popleft() raises IndexError
        throw std::logic_error("task queue is empty");
    }
    const WorkerGroup* group = find_worker_group(worker_group_id);
    if (group == nullptr) {
        throw std::invalid_argument("unknown worker group: " + worker_group_id);
    }
    // Pop task from the front of the queue (FIFO).
    const Task task = task_queue_.front();
    task_queue_.pop_front();
    for (const ActorSpec& actor : group->actors()) {
        schedule_task_on_actor(actor.worker_id, task);
    }
}

void ActorPool::schedule_task_on_actor(const std::string& worker_id, const Task& task) {
    // lines 1241-1260
    ReadyActor* actor = find_ready_actor(worker_id);
    if (actor == nullptr) {
        throw std::logic_error("ready actor is missing: " + worker_id);
    }
    // idle_slots[0] -- the first available idle slot.
    const std::vector<std::size_t> idle = actor->idle_slot_indices();
    if (idle.empty()) {
        throw std::logic_error("No idle slots found on actor " + actor_label(*actor) + " for scheduling.");
    }
    const std::size_t index = idle[0];
    SlotData data;
    data.task = task;
    data.scheduled_time = now();
    // actor.actor_ref.process_data.remote(stage_worker.TaskData(task.task_data)) (lines 1252-1255)
    data.object_ref = runtime_.process_data(worker_id, task.task_data);
    actor->slot(index).set_task(data);
    // actor.last_became_idle_time = None (line 1259)
    actor->clear_last_became_idle_time();
}

void ActorPool::schedule_new_tasks() {
    // lines 1262-1272
    while (true) {
        if (task_queue_.empty()) {
            break;
        }
        std::string worker_group_id;
        if (!pick_worker_group_for_task(task_queue_.front(), &worker_group_id)) {
            break;
        }
        schedule_task_on_worker_group(worker_group_id);
    }
}

bool ActorPool::process_completed_task(const std::string& worker_id, std::size_t slot_index) {
    // lines 1422-1459
    ReadyActor* actor = find_ready_actor(worker_id);
    if (actor == nullptr) {
        throw std::logic_error("ready actor is missing: " + worker_id);
    }
    if (!actor->slot(slot_index).has_task()) {
        throw std::logic_error("slot has no task: " + worker_id);
    }
    const std::size_t slot_num = slot_index;
    const ObjectHandle dynamic_ref = actor->slot(slot_num).get_task().object_ref;
    // refs = list(ray.get(dynamic_ref)) (lines 1429-1435)
    const TaskResult result = runtime_.get_result(dynamic_ref);
    const TaskResultMetadata& metadata = result.metadata;
    if (result.out_data.size() != metadata.num_returns) {
        throw std::invalid_argument("Number of output references (" + std::to_string(result.out_data.size()) +
                                    ") does not match the specified number of outputs (" +
                                    std::to_string(metadata.num_returns) + ")");
    }
    // Only update metrics for the primary actor. This is rank=0 for spmd.
    if (actor->spec().is_primary) {
        // self._task_result_metadatas.append(metadata), a deque with maxlen (lines 489-491, 1444).
        task_result_metadatas_.push_back(metadata);
        while (task_result_metadatas_.size() > kMaxQueuedTaskMetadatas) {
            task_result_metadatas_.pop_front();
        }
        // Unless told not to, ignore the data and continue on (lines 1446-1450).
        if (!metadata.failure_info.should_process_further) {
            ++num_null_tasks_;
        } else {
            Task completed;
            completed.task_data = result.out_data;
            completed.origin_node_id = pipelines::streaming::NodeId::named(actor->spec().node);
            completed_tasks_.push_back(completed);
        }
        ++num_completed_tasks_;
        // Number of tasks spawned dynamically from this stage (lines 1452-1454).
        if (metadata.num_returns > stage_batch_size_) {
            num_dynamically_spawned_tasks_ +=
                static_cast<long long>(metadata.num_returns - stage_batch_size_);
        }
    }
    // Mark the slot as empty (line 1458).
    actor->slot(slot_num).clear_task();
    return metadata.failure_info.should_restart_worker;
}

void ActorPool::process_completed_tasks() {
    // lines 1274-1319
    // get the object refs of all in-flight tasks
    std::vector<InflightTask> inflight;
    std::vector<std::string> ready_wgs;
    for (const WorkerGroup& group : worker_groups_) {
        if (group.state() == WorkerGroupState::kReady) {
            ready_wgs.push_back(group.id());
        }
    }
    for (const std::string& group_id : ready_wgs) {
        const WorkerGroup* group = find_worker_group(group_id);
        for (const ActorSpec& actor_spec : group->actors()) {
            const ReadyActor* actor = find_ready_actor(actor_spec.worker_id);
            if (actor == nullptr) {
                throw std::logic_error("ready actor is missing: " + actor_spec.worker_id);
            }
            for (std::size_t i = 0; i < actor->num_slots(); ++i) {
                if (!actor->slot(i).has_task()) {
                    continue;
                }
                InflightTask entry;
                entry.worker_group_id = group_id;
                entry.worker_id = actor_spec.worker_id;
                entry.slot_index = i;
                // For non-SPMD actors, rank is None, so treat them as primary (line 1283).
                entry.is_primary = actor_spec.is_primary;
                entry.object_ref = actor->slot(i).get_task().object_ref;
                inflight.push_back(entry);
            }
        }
    }

    // find completed tasks using parallel polling (lines 1290-1303)
    std::vector<std::size_t> finished;
    for (const std::vector<std::size_t>& chunk : split_by_chunk_size(inflight.size(), params_.max_tasks_to_poll_per_chunk)) {
        std::vector<ObjectHandle> refs;
        for (std::size_t index : chunk) {
            refs.push_back(inflight[index].object_ref);
        }
        const std::vector<ObjectHandle> ready = runtime_.wait_ready(refs);
        for (ObjectHandle ref : ready) {
            bool found = false;
            for (std::size_t index : chunk) {
                if (inflight[index].object_ref == ref) {
                    finished.push_back(index);
                    found = true;
                    break;
                }
            }
            if (!found) {
                throw std::logic_error("ray.wait returned a reference outside its chunk");
            }
        }
    }

    // Process completed tasks and collect worker groups to kill if needed (lines 1305-1313)
    std::set<std::string> wgs_to_kill;
    std::vector<std::string> kill_order;
    for (std::size_t index : finished) {
        const InflightTask& entry = inflight[index];
        if (process_completed_task(entry.worker_id, entry.slot_index) && wgs_to_kill.count(entry.worker_group_id) == 0) {
            wgs_to_kill.insert(entry.worker_group_id);
            kill_order.push_back(entry.worker_group_id);
        }
    }
    for (const std::string& group_id : kill_order) {
        delete_worker_group(group_id);
    }

    // Update idle timestamps for actors that became idle after processing completions (lines 1315-1319)
    const double now_time = now();
    for (ReadyActor& actor : ready_actors_) {
        if (actor.num_used_slots() == 0 && !actor.has_last_became_idle_time()) {
            actor.set_last_became_idle_time(now_time);
        }
    }
}

bool ActorPool::attempt_steal_one_task(const std::string& donor_worker_id, const std::string& receiver_worker_id) {
    // lines 1321-1372
    ReadyActor* donor = find_ready_actor(donor_worker_id);
    ReadyActor* receiver = find_ready_actor(receiver_worker_id);
    if (donor == nullptr || receiver == nullptr) {
        throw std::logic_error("ready actor is missing in steal attempt");
    }
    if (donor->num_used_slots() <= 1) {
        return false;
    }
    if (receiver->num_empty_slots() <= 0) {
        return false;
    }
    // Pick the most recently scheduled slot; that is most likely still queued/not started
    // (lines 1336-1341). max() keeps the first of equal maximums.
    const std::vector<std::size_t> used = donor->used_slot_indices();
    if (used.empty()) {
        return false;
    }
    std::size_t candidate_index = used[0];
    for (std::size_t index : used) {
        if (donor->slot(index).get_task().scheduled_time > donor->slot(candidate_index).get_task().scheduled_time) {
            candidate_index = index;
        }
    }
    const SlotData candidate = donor->slot(candidate_index).get_task();
    const Task task_to_steal = candidate.task;

    // Ask donor worker to remove the task from its internal queues if it hasn't started (lines 1344-1359).
    bool did_cancel = false;
    try {
        did_cancel = runtime_.cancel_task(donor_worker_id, task_to_steal.task_data);
    } catch (const std::exception& error) {
        // raise RuntimeError(f"Failed to request cancel from donor ...") from e (lines 1353-1355)
        throw std::runtime_error(std::string("Failed to request cancel from donor ") + donor_worker_id + ": " +
                                 error.what());
    }
    if (!did_cancel) {
        return false;
    }
    // Now cancel the remote process_data call, clear the slot, and requeue the task (lines 1361-1372).
    runtime_.cancel_object(std::vector<ObjectHandle>(1, candidate.object_ref));
    donor->slot(candidate_index).clear_task();
    // Requeue stolen task at the front so it is scheduled immediately (likely to receiver).
    task_queue_.push_front(task_to_steal);
    return true;
}

void ActorPool::work_steal() {
    // lines 1374-1420
    if (ready_actors_.empty()) {
        return;
    }
    std::vector<std::string> ready_list;
    for (const ReadyActor& actor : ready_actors_) {
        ready_list.push_back(actor.worker_id());
    }
    const double now_time = now();
    std::vector<std::string> idle_receivers;
    for (const std::string& worker_id : ready_list) {
        const ReadyActor* actor = find_ready_actor(worker_id);
        if (actor->num_used_slots() == 0 && actor->num_empty_slots() > 0 && actor->has_last_became_idle_time() &&
            (now_time - actor->last_became_idle_time()) >= params_.work_steal_idle_threshold_s) {
            idle_receivers.push_back(worker_id);
        }
    }
    if (idle_receivers.empty()) {
        return;
    }
    std::vector<std::string> donors;
    for (const std::string& worker_id : ready_list) {
        if (find_ready_actor(worker_id)->num_used_slots() > 1) {
            donors.push_back(worker_id);
        }
    }
    if (donors.empty()) {
        return;
    }

    // Try to give one task to each idle receiver if possible (lines 1400-1420).
    std::size_t donor_index = 0;
    for (const std::string& receiver_id : idle_receivers) {
        std::size_t attempts = 0;
        bool stolen = false;
        while (attempts < donors.size() && !stolen) {
            const std::string donor_id = donors[donor_index % donors.size()];
            ++donor_index;
            ++attempts;
            if (donor_id == receiver_id) {
                continue;
            }
            if (find_ready_actor(donor_id)->num_used_slots() <= 1) {
                continue;
            }
            stolen = attempt_steal_one_task(donor_id, receiver_id);
        }
    }
}

void ActorPool::update() {
    // lines 1470-1494, in upstream order.
    // 1. Adjust slot counts on ready actors if needed
    maybe_resize_num_slots_per_actor();
    // 2. Check for completed node setups and advance waiting/setup actors
    check_pending_node_setup_actors();
    // 3. Check for completed individual setups and move actors to ready
    move_pending_actors_to_ready();
    // 4. Apply any requested actor additions or deletions
    adjust_actors();
    // 5. Restart long-running actors if configured to do so
    maybe_restart_long_running_actor();
    // 6. Check for and process results from completed tasks
    process_completed_tasks();
    // 7. Schedule new tasks onto idle slots of ready actors
    schedule_new_tasks();
    if (params_.enable_work_stealing) {
        // 8. Rebalance queued tasks via work-stealing.
        work_steal();
        // 9. Schedule any stolen tasks.
        schedule_new_tasks();
    }
}

void ActorPool::actor_setup_completed(const std::string& worker_id) {
    // Port-only convenience (not in upstream); see the header.
    if (!has_actor(worker_id)) {
        throw std::invalid_argument("no actor named " + worker_id);
    }
    check_pending_node_setup_actors();
    move_pending_actors_to_ready();
}

bool ActorPool::has_actor(const std::string& worker_id) const {
    if (find_ready_actor(worker_id) != nullptr) {
        return true;
    }
    for (const PendingActor& actor : pending_actors_) {
        if (actor.spec.worker_id == worker_id) {
            return true;
        }
    }
    for (const auto& entry : pending_node_actors_) {
        if (entry.second.spec.worker_id == worker_id) {
            return true;
        }
    }
    for (const auto& entry : actors_waiting_for_node_setup_) {
        for (const PendingActor& actor : entry.second) {
            if (actor.spec.worker_id == worker_id) {
                return true;
            }
        }
    }
    return false;
}

bool ActorPool::has_pending_node_actor(const std::string& node) const {
    for (const auto& entry : pending_node_actors_) {
        if (entry.first == node) {
            return true;
        }
    }
    return false;
}

const WorkerGroup* ActorPool::find_worker_group(const std::string& id) const {
    for (const WorkerGroup& group : worker_groups_) {
        if (group.id() == id) {
            return &group;
        }
    }
    return nullptr;
}

WorkerGroup* ActorPool::find_worker_group(const std::string& id) {
    for (WorkerGroup& group : worker_groups_) {
        if (group.id() == id) {
            return &group;
        }
    }
    return nullptr;
}

const ReadyActor* ActorPool::find_ready_actor(const std::string& worker_id) const {
    for (const ReadyActor& actor : ready_actors_) {
        if (actor.worker_id() == worker_id) {
            return &actor;
        }
    }
    return nullptr;
}

ReadyActor* ActorPool::find_ready_actor(const std::string& worker_id) {
    for (ReadyActor& actor : ready_actors_) {
        if (actor.worker_id() == worker_id) {
            return &actor;
        }
    }
    return nullptr;
}

}  // namespace ray_utils
}  // namespace cosmos_xenna
}  // namespace curator
