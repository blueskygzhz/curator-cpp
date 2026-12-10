#ifndef CURATOR_THIRD_PARTY_COSMOS_XENNA_RAY_UTILS_ACTOR_POOL_H
#define CURATOR_THIRD_PARTY_COSMOS_XENNA_RAY_UTILS_ACTOR_POOL_H

// Port of the scheduling logic of class ActorPool from upstream cosmos-xenna v0.2.0
// cosmos_xenna/ray_utils/actor_pool.py. The actor lifecycle (actor creation, ray.wait / ray.get,
// ray.kill, the NCCL port registry, setup_on_node / setup handshakes) is not ported; the Ray calls the
// scheduling logic makes are behind ActorRuntime, and the pool is told when an actor becomes ready.
//
// Ported, with the upstream lines in the .cc:
//   * _Slot (62-75) and _SlotData (52-58): occupation and release of a slot.
//   * _ReadyActor (79-148): slots, num_slots / num_used_slots / num_empty_slots / used_slots /
//     idle_slots, and maybe_resize_num_slots_per_actor (130-138).
//   * _find_worker_groups_with_free_slots (1025-1042) and _pick_worker_group_for_task (1044-1093),
//     including the penalty_key selection rule (1062-1079): local before remote, then the fewest used
//     slots, ties broken by worker group insertion order.
//   * _schedule_task_on_worker_group (1233-1239), _schedule_task_on_actor (1241-1260) and
//     _schedule_new_tasks (1262-1272): FIFO from the head of the task queue.
//   * _process_completed_task (1422-1459) and _process_completed_tasks (1274-1319): the completed
//     task queue, the is_primary rule (rank 0 or None), the num_returns check, and the restart signal.
//   * _attempt_steal_one_task (1321-1372) and _work_steal (1374-1420): donor and receiver selection,
//     cancelling a task that has not started, and requeueing it at the head of the task queue.
//   * add_task (643-644), has_free_slots (646-647), the num_* statistics (543-586),
//     set_num_slots_per_actor (633-636) and maybe_increase_slots_per_actor (638-641).
//   * update (1470-1494), for the phases that are scheduling only: resize slots, process completed
//     tasks (6), schedule (7), work steal (8) and schedule again (9).
//
// Not ported:
//   * The node setup and individual setup state machines (_create_actor_for_worker_group,
//     _add_node_actor, _add_pending_actor, _move_pending_actor_to_ready_or_handle_failure,
//     _move_pending_node_actor_to_pending, _check_pending_node_setup_actors,
//     _move_pending_actors_to_ready, _adjust_actors, _maybe_restart_long_running_actor,
//     delete_worker_groups). They depend on ray.remote, ray.get and ray.wait on setup calls. The pool
//     therefore reports no pending actor counts: num_pending_actors and num_actors upstream count
//     actors in setup, which this port has no state for.
//   * SPMD worker groups, the NCCL rendezvous and the port registry.
//   * _try_delete_pending_actor / _try_delete_node_setup_actor /
//     _try_delete_waiting_for_node_setup_actor. delete_worker_group only sees actors of this port's
//     two states (ready or not created yet).
//   * Logging, the warning for an unknown actor id, the metrics counters, the rate estimator,
//     make_stats / calc_median_rate_estimate / to_stats, get_actor_ids and stop.
//   * The _task_result_metadatas ring keeps the loopback of _MAX_QUEUED_TASK_METADATAS (10000).
//
// Python -> C++ mapping:
//   Task (actor_pool.py:210)        -> pipelines::streaming::Task (streaming_queue.h), the same type
//                                     the Queue port uses: task_data plus origin_node_id.
//   ray.ObjectRef                   -> ObjectHandle; the dynamic reference of a finished process_data
//                                     call is passed to ActorRuntime::get_result.
//   _SlotData.object_ref            -> ObjectHandle.
//   pool actor / worker ids         -> std::string.
//   worker_group.actors (a set)     -> WorkerGroupSpec::actors (a vector, in the order the caller
//                                     creates them). Every worker group in the fixture has one actor,
//                                     so the container order is not observable there.
//   time.time()                     -> Clock, a std::function<double()> (default: wall clock).
//   RuntimeError / AssertionError   -> std::runtime_error / std::logic_error; a num_returns mismatch
//                                     is std::invalid_argument (ValueError).

#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <string>
#include <vector>

#include "curator/third_party/cosmos_xenna/pipelines/private/streaming_queue.h"
#include "curator/third_party/cosmos_xenna/ray_utils/stage_worker.h"

namespace curator {
namespace cosmos_xenna {
namespace ray_utils {

// actor_pool.Task: the refs of one task and the node their data is on.
using Task = pipelines::streaming::Task;
// ray.ObjectRef stand-in.
using ObjectHandle = std::int64_t;
// time.time(), in seconds.
using Clock = std::function<double()>;

// actor_pool.PoolParams (lines 224-231). Defaults are upstream's.
struct PoolParams {
    bool enable_work_stealing = false;
    double work_steal_idle_threshold_s = 1.0;
    long long max_tasks_to_poll_per_chunk = 8;
};

// _SlotData (lines 51-58): the task in a slot, when it was scheduled, and its process_data reference.
struct SlotData {
    Task task;
    double scheduled_time = 0.0;
    ObjectHandle object_ref = 0;
};

// _Slot (lines 61-75). An empty slot holds no task; get_task on an empty slot is upstream's assert.
class Slot {
public:
    Slot() : has_task_(false) {}
    explicit Slot(const SlotData& task) : has_task_(true), task_(task) {}

    bool has_task() const { return has_task_; }
    // Throws std::logic_error when the slot is empty (upstream asserts, line 71).
    const SlotData& get_task() const;
    void clear_task();
    // Upstream assigns idle_slot.task = _SlotData(...).
    void set_task(const SlotData& task);

private:
    bool has_task_;
    SlotData task_;
};

// The fields of _WorkerGroup.actor (worker metadata) that the scheduling logic reads.
struct ActorSpec {
    std::string worker_id;
    std::string node;
    // rank == 0 or rank is None (line 1283). A non-SPMD actor is primary.
    bool is_primary = true;
};

// _WorkerGroupState (lines 292-294).
enum class WorkerGroupState { kWaitingForSetup = 0, kReady = 1 };

// The parts of resources.WorkerGroup that the scheduling logic reads: the id, the node of each
// allocation (node_id / primary_node_id, lines 309-317) and the actors of the group.
struct WorkerGroupSpec {
    std::string id;
    // resources.WorkerGroup.allocations[i].node, in allocation order.
    std::vector<std::string> allocation_nodes;
    std::vector<ActorSpec> actors;
};

// _WorkerGroup (lines 297-317), scheduling view.
class WorkerGroup {
public:
    WorkerGroup(WorkerGroupSpec worker_group_spec, WorkerGroupState initial_state);

    const std::string& id() const { return id_; }
    WorkerGroupState state() const { return state_; }
    void set_state(WorkerGroupState new_state) { state_ = new_state; }
    const std::vector<ActorSpec>& actors() const { return actors_; }

    // node_id: the node when the group has exactly one allocation, else none.
    bool has_node_id() const { return allocation_nodes_.size() == 1; }
    const std::string& node_id() const { return allocation_nodes_.front(); }
    // primary_node_id: the node of the first allocation.
    bool has_primary_node_id() const { return !allocation_nodes_.empty(); }
    const std::string& primary_node_id() const { return allocation_nodes_.front(); }

private:
    std::string id_;
    std::vector<std::string> allocation_nodes_;
    std::vector<ActorSpec> actors_;
    WorkerGroupState state_;
};

// What ray.get of the dynamic reference of a finished process_data call produced: the
// TaskResultMetadata and the output data references (lines 1429-1440).
struct TaskResult {
    TaskResultMetadata metadata;
    std::vector<ObjectHandle> out_data;
};

// The Ray calls the scheduling logic makes. Implementations stand in for the actors.
class ActorRuntime {
public:
    virtual ~ActorRuntime() = default;

    // actor.process_data.remote(TaskData(task.data)). Returns the reference of the call.
    virtual ObjectHandle process_data(const std::string& worker_id, const std::vector<ObjectHandle>& data_refs) = 0;

    // actor.cancel_task.remote(TaskData(task.data)) followed by ray.get: true when the actor removed
    // the queued task. An implementation may throw (ray.get rethrows an actor exception).
    virtual bool cancel_task(const std::string& worker_id, const std::vector<ObjectHandle>& data_refs) = 0;

    // ray.wait(object_refs, num_returns=len(object_refs), timeout=0): the finished references.
    virtual std::vector<ObjectHandle> wait_ready(const std::vector<ObjectHandle>& object_refs) = 0;

    // ray.cancel(object_refs). Best effort, as upstream ignores its exceptions.
    virtual void cancel_object(const std::vector<ObjectHandle>& object_refs) = 0;

    // ray.get(dynamic_ref) followed by ray.get(metadata_ref): the metadata and the output references.
    virtual TaskResult get_result(ObjectHandle dynamic_ref) = 0;

    // ray.kill(actor). Called when the pool deletes a ready actor.
    virtual void kill(const std::string& worker_id) = 0;
};

// _ReadyActor (lines 78-148), scheduling view.
class ReadyActor {
public:
    ReadyActor(ActorSpec actor_spec, std::size_t slot_count, double idle_time);

    const ActorSpec& spec() const { return spec_; }
    const std::string& worker_id() const { return spec_.worker_id; }

    std::size_t num_slots() const { return slots_.size(); }
    std::size_t num_used_slots() const;
    std::size_t num_empty_slots() const;
    bool is_running() const { return num_used_slots() > 0; }
    // Indices of the occupied slots, in order (used_slots).
    std::vector<std::size_t> used_slot_indices() const;
    // Indices of the empty slots, in order (idle_slots).
    std::vector<std::size_t> idle_slot_indices() const;

    const Slot& slot(std::size_t index) const { return slots_.at(index); }
    Slot& slot(std::size_t index) { return slots_.at(index); }

    // maybe_resize_num_slots_per_actor (130-138). Throws std::runtime_error when the target is lower.
    void maybe_resize_num_slots_per_actor(std::size_t new_slots_per_actor);

    // last_became_idle_time: none while the actor has a task in any slot.
    bool has_last_became_idle_time() const { return has_idle_time_; }
    double last_became_idle_time() const { return idle_time_; }
    void set_last_became_idle_time(double time);
    void clear_last_became_idle_time();

private:
    ActorSpec spec_;
    std::deque<Slot> slots_;
    bool has_idle_time_;
    double idle_time_;
};

// The scheduling part of ActorPool. See the header comment for the boundary.
class ActorPool {
public:
    ActorPool(std::string pool_name, std::size_t slot_count, std::size_t stage_batch_size, PoolParams params,
              ActorRuntime& runtime, Clock clock = Clock());

    const std::string& name() const { return name_; }
    std::size_t slots_per_actor() const { return slots_per_actor_; }

    // Lines 543-586.
    std::size_t num_used_slots() const;
    std::size_t num_empty_slots() const;
    bool has_work_or_completed() const;
    std::size_t num_ready_actors() const { return ready_actors_.size(); }
    std::size_t num_running_actors() const;
    std::size_t num_idle_actors() const;

    long long num_null_tasks() const { return num_null_tasks_; }
    long long num_completed_tasks() const { return num_completed_tasks_; }
    long long num_dynamically_spawned_tasks() const { return num_dynamically_spawned_tasks_; }

    // The task queue in order (read-only view).
    const std::deque<Task>& task_queue() const { return task_queue_; }
    // completed_tasks (lines 550-552).
    const std::deque<Task>& completed_tasks() const { return completed_tasks_; }
    // The head of the completed task queue; false when it is empty.
    bool pop_completed_task(Task* out);
    // _task_result_metadatas, oldest first.
    const std::deque<TaskResultMetadata>& task_result_metadatas() const { return task_result_metadatas_; }

    // lines 633-636: lowering the slot count throws std::runtime_error.
    void set_num_slots_per_actor(std::size_t target);
    // lines 638-641.
    void maybe_increase_slots_per_actor(std::size_t target);
    // lines 643-644.
    void add_task(const Task& task);
    // lines 646-647.
    bool has_free_slots() const;

    // Adds a worker group whose actors still have to be set up (a Ray-side step). Throws
    // std::invalid_argument for an empty group or a duplicate id.
    void add_worker_group(const WorkerGroupSpec& spec);
    // The setup of one actor finished: it becomes a ready actor with slots_per_actor empty slots.
    // Throws std::invalid_argument when no group contains the worker or it is already ready.
    void actor_setup_completed(const std::string& worker_id);
    // _delete_worker_group (1102-1114) without the allocator and the port registry: tasks in the
    // deleted actors' slots go back to the head of the task queue, in slot order.
    void delete_worker_group(const std::string& worker_group_id);

    // _maybe_resize_num_slots_per_actor (1095-1100).
    void maybe_resize_num_slots_per_actor();
    // _find_worker_groups_with_free_slots (1025-1042).
    std::vector<std::string> find_worker_groups_with_free_slots() const;
    // _pick_worker_group_for_task (1044-1093). Returns false when no group has a free slot.
    bool pick_worker_group_for_task(const Task& task, std::string* worker_group_id) const;
    // _schedule_task_on_worker_group (1233-1239).
    void schedule_task_on_worker_group(const std::string& worker_group_id);
    // _schedule_task_on_actor (1241-1260).
    void schedule_task_on_actor(const std::string& worker_id, const Task& task);
    // _schedule_new_tasks (1262-1272).
    void schedule_new_tasks();
    // _process_completed_task (1422-1459). Returns the should_restart_worker flag.
    bool process_completed_task(const std::string& worker_id, std::size_t slot_index);
    // _process_completed_tasks (1274-1319).
    void process_completed_tasks();
    // _attempt_steal_one_task (1321-1372).
    bool attempt_steal_one_task(const std::string& donor_worker_id, const std::string& receiver_worker_id);
    // _work_steal (1374-1420).
    void work_steal();
    // The scheduling phases of update (1470-1494): slots, completed tasks, schedule, steal, schedule.
    void update();

    // Worker group state and ready actors, in insertion order (diagnostics and tests).
    const std::vector<WorkerGroup>& worker_groups() const { return worker_groups_; }
    const std::vector<ReadyActor>& ready_actors() const { return ready_actors_; }
    const WorkerGroup* find_worker_group(const std::string& id) const;
    const ReadyActor* find_ready_actor(const std::string& worker_id) const;
    ReadyActor* find_ready_actor(const std::string& worker_id);

private:
    // The fields of _process_completed_tasks' in-flight map, in insertion order.
    struct InflightTask {
        std::string worker_group_id;
        std::string worker_id;
        std::size_t slot_index;
        bool is_primary;
        ObjectHandle object_ref;
    };

    double now() const { return clock_(); }
    WorkerGroup* find_worker_group(const std::string& id);

    std::string name_;
    std::size_t slots_per_actor_;
    std::size_t stage_batch_size_;
    PoolParams params_;
    ActorRuntime& runtime_;
    Clock clock_;

    std::vector<WorkerGroup> worker_groups_;
    std::vector<ReadyActor> ready_actors_;
    std::deque<Task> task_queue_;
    std::deque<Task> completed_tasks_;

    long long num_null_tasks_;
    long long num_completed_tasks_;
    long long num_dynamically_spawned_tasks_;
    std::deque<TaskResultMetadata> task_result_metadatas_;
};

}  // namespace ray_utils
}  // namespace cosmos_xenna
}  // namespace curator

#endif  // CURATOR_THIRD_PARTY_COSMOS_XENNA_RAY_UTILS_ACTOR_POOL_H
