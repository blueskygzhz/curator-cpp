// Scheduling logic of upstream cosmos-xenna v0.2.0 ActorPool (cosmos_xenna/ray_utils/actor_pool.py),
// ported without the Ray calls. Each function names the upstream lines it reproduces; see the header
// for the boundary and for what is not ported.

#include "curator/third_party/cosmos_xenna/ray_utils/actor_pool.h"

#include <algorithm>
#include <chrono>
#include <cstddef>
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

ReadyActor::ReadyActor(ActorSpec actor_spec, std::size_t slot_count, double idle_time)
    : spec_(std::move(actor_spec)), has_idle_time_(true), idle_time_(idle_time) {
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
      actors_(std::move(worker_group_spec.actors)),
      state_(initial_state) {}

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
      num_dynamically_spawned_tasks_(0) {}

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

void ActorPool::add_worker_group(const WorkerGroupSpec& spec) {
    if (spec.actors.empty()) {
        throw std::invalid_argument("worker group has no actors");
    }
    if (find_worker_group(spec.id) != nullptr) {
        throw std::invalid_argument("worker group already exists: " + spec.id);
    }
    // self._worker_groups[worker_group.worker_group.id] = worker_group (line 805). The group starts
    // in WAITING_FOR_SETUP (line 786) and becomes READY once every actor is ready (lines 883-896).
    worker_groups_.emplace_back(spec, WorkerGroupState::kWaitingForSetup);
}

void ActorPool::actor_setup_completed(const std::string& worker_id) {
    // _move_pending_actor_to_ready_or_handle_failure, the success branch (lines 866-881).
    if (find_ready_actor(worker_id) != nullptr) {
        throw std::invalid_argument("actor is already ready: " + worker_id);
    }
    WorkerGroup* group = nullptr;
    ActorSpec spec;
    for (WorkerGroup& candidate : worker_groups_) {
        for (const ActorSpec& actor : candidate.actors()) {
            if (actor.worker_id == worker_id) {
                group = &candidate;
                spec = actor;
                break;
            }
        }
        if (group != nullptr) {
            break;
        }
    }
    if (group == nullptr) {
        throw std::invalid_argument("no worker group contains actor: " + worker_id);
    }
    // line 877: a newly ready actor belongs to a group that is still waiting for setup.
    if (group->state() != WorkerGroupState::kWaitingForSetup) {
        throw std::logic_error("worker group is not waiting for setup: " + group->id());
    }
    ready_actors_.emplace_back(spec, slots_per_actor_, now());
    // _move_worker_group_to_ready_if_all_actors_ready (lines 883-896).
    bool all_ready = true;
    for (const ActorSpec& actor : group->actors()) {
        if (find_ready_actor(actor.worker_id) == nullptr) {
            all_ready = false;
            break;
        }
    }
    if (all_ready) {
        group->set_state(WorkerGroupState::kReady);
    }
}

void ActorPool::delete_worker_group(const std::string& worker_group_id) {
    // _delete_worker_group (lines 1102-1114): the allocator and the port registry calls are Ray side.
    WorkerGroup* group = find_worker_group(worker_group_id);
    if (group == nullptr) {
        throw std::invalid_argument("unknown worker group: " + worker_group_id);
    }
    const std::vector<ActorSpec> actors = group->actors();
    for (std::size_t i = 0; i < worker_groups_.size(); ++i) {
        if (worker_groups_[i].id() == worker_group_id) {
            worker_groups_.erase(worker_groups_.begin() + static_cast<std::ptrdiff_t>(i));
            break;
        }
    }
    for (const ActorSpec& actor : actors) {
        // _try_delete_ready_actor (lines 1140-1155): the tasks of the actor's slots go back to the
        // head of the queue, in slot order, then the actor is killed.
        for (std::size_t i = 0; i < ready_actors_.size(); ++i) {
            if (ready_actors_[i].worker_id() != actor.worker_id) {
                continue;
            }
            ReadyActor& ready = ready_actors_[i];
            for (std::size_t index : ready.used_slot_indices()) {
                task_queue_.push_front(ready.slot(index).get_task().task);
            }
            runtime_.kill(actor.worker_id);
            ready_actors_.erase(ready_actors_.begin() + static_cast<std::ptrdiff_t>(i));
            break;
        }
        // An actor of a group that never became ready has no runtime state here (its setup calls
        // belong to the Ray side), so there is nothing to kill.
    }
}

void ActorPool::maybe_resize_num_slots_per_actor() {
    // lines 1095-1100
    for (ReadyActor& actor : ready_actors_) {
        actor.maybe_resize_num_slots_per_actor(slots_per_actor_);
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
    // lines 1470-1494, the scheduling phases only. Phase 1: adjust slot counts on ready actors.
    maybe_resize_num_slots_per_actor();
    // Phases 2-5 (node setup, individual setup, actor creation/deletion, long-running restarts) are
    // Ray-side state and are not modelled here.
    // 6. Check for and process results from completed tasks.
    process_completed_tasks();
    // 7. Schedule new tasks onto idle slots of ready actors.
    schedule_new_tasks();
    if (params_.enable_work_stealing) {
        // 8. Rebalance queued tasks via work-stealing.
        work_steal();
        // 9. Schedule any stolen tasks.
        schedule_new_tasks();
    }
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
