#ifndef CURATOR_THIRD_PARTY_COSMOS_XENNA_RAY_UTILS_ACTOR_POOL_H
#define CURATOR_THIRD_PARTY_COSMOS_XENNA_RAY_UTILS_ACTOR_POOL_H

// Port of the scheduling logic of class ActorPool from upstream cosmos-xenna v0.2.0
// cosmos_xenna/ray_utils/actor_pool.py. The Ray calls the pool makes (actor creation, ray.wait / ray.get,
// ray.kill, ray.cancel, the setup_on_node / setup calls) are behind ActorRuntime. The pool reads the state of
// those calls through the runtime, so an implementation decides when a call has completed.
//
// Ported, with the upstream lines in the .cc:
//   * _Slot (62-75) and _SlotData (52-58): occupation and release of a slot.
//   * _ReadyActor (79-148): slots, num_slots / num_used_slots / num_empty_slots / used_slots /
//     idle_slots, and maybe_resize_num_slots_per_actor (130-138).
//   * _WorkerGroup (297-317), _WorkerGroupState (292-294), _PendingNodeActor (150-167),
//     _ActorWaitingForNodeSetup (170-184) and _PendingActor (187-206): the pool's actor states.
//   * num_pending_actors / num_actors (562-582), add_actor_to_delete (627-628) and add_actor_to_create
//     (630-631).
//   * _create_actor_for_worker_group (659-740), _add_worker_group (779-805), _add_actor_to_waiting_list
//     (807-814), _add_node_setup_actor (816-824) and _add_pending_actor (826-835).
//   * _move_pending_actor_to_ready_or_handle_failure (837-881), _move_worker_group_to_ready_if_all_actors_ready
//     (883-896), _move_pending_actors_to_ready (898-919), _move_pending_node_actor_to_pending (921-959) and
//     _check_pending_node_setup_actors (961-979), with is_significant_job_failure (242-289) for the
//     max_setup_failure_percentage rule.
//   * _maybe_restart_long_running_actor (981-1023).
//   * _find_worker_groups_with_free_slots (1025-1042) and _pick_worker_group_for_task (1044-1093),
//     including the penalty_key selection rule (1062-1079): local before remote, then the fewest used
//     slots, ties broken by worker group insertion order.
//   * _maybe_resize_num_slots_per_actor (1095-1100), _delete_worker_group (1102-1114), _delete_actor
//     (1116-1127), _try_delete_pending_actor (1129-1138), _try_delete_ready_actor (1140-1155),
//     _try_delete_node_setup_actor (1157-1188), _try_delete_waiting_for_node_setup_actor (1190-1216),
//     delete_worker_groups (1218-1221) and _adjust_actors (1223-1231).
//   * SPMD (is_spmd, actor_pool.py 473): _get_rendevous_params_for_node (368-391) through
//     ActorRuntime::pick_rendezvous, _NodePortRegistry (320-346) and ClusterPortRegistry (349-364),
//     _find_rendevous_params_for_worker_group (747-777), the per-GPU split of _add_worker_group (779-805), the SPMD
//     branch of _create_actor_for_worker_group (659-740: rank, local_rank, world_size, rendezvous, the one-GPU
//     check, the env vars, no CUDA_VISIBLE_DEVICES), the port release in _delete_worker_group (1109-1110), the
//     primary rule (rank 0, line 1283), and the restart that is disabled for SPMD (988-989).
//   * _schedule_task_on_worker_group (1233-1239), _schedule_task_on_actor (1241-1260) and
//     _schedule_new_tasks (1262-1272): FIFO from the head of the task queue.
//   * _process_completed_task (1422-1459) and _process_completed_tasks (1274-1319): the completed
//     task queue, the is_primary rule (rank 0 or None), the num_returns check, and the restart signal.
//   * _attempt_steal_one_task (1321-1372) and _work_steal (1374-1420): donor and receiver selection,
//     cancelling a task that has not started, and requeueing it at the head of the task queue.
//   * add_task (643-644), has_free_slots (646-647), the num_* statistics (543-586),
//     set_num_slots_per_actor (633-636) and maybe_increase_slots_per_actor (638-641).
//   * update (1470-1494): all nine phases, in upstream order.
//
// Not ported:
//   * ray.util.get_node_ip_address and portpicker.pick_unused_port run on the node in upstream. They are the two
//     ActorRuntime primitives node_ip / pick_unused_port; the retry loop of _get_rendevous_params_for_node is
//     ActorRuntime::pick_rendezvous, which the runtime may override.
//   * resources.WorkerResources.from_internal: the caller gives each SPMD allocation's node and GPU indices (the
//     allocator's public indices), as WorkerGroupSpec documents. The allocator calls (add_worker / remove_worker)
//     are not made here: they are reported to a WorkerGroupObserver (set_worker_group_observer) at the same points. The
//     worker group's allocation nodes and GPU indices (WorkerGroupSpec::allocation_gpu_indices, which LoopPool
//     reads through the allocator) are the only placement data the pool reads.
//   * stop(), make_stats / calc_median_rate_estimate / to_stats, get_actor_ids, the rate estimator, the
//     metrics counters and logging. The _task_result_metadatas ring keeps the loopback of
//     _MAX_QUEUED_TASK_METADATAS (10000).
//   * _try_delete_* of an unknown actor: upstream logs a warning; the port has no log.
//
// Deviations from upstream (each also noted where it is implemented):
//   * Actor ids. Upstream always names an actor "<pool>-<n>" (_make_actor_id). The port does the same when a
//     spec's worker_id is empty; a non-empty worker_id is used as given (the unit checks name their actors).
//     A restarted group gets new ids from the pool, as upstream does.
//   * A non-SPMD group may hold several actors on its one allocation node. Upstream creates exactly one
//     actor per non-SPMD group. The unit checks use multi-actor groups for the SPMD-like scenarios.
//   * add_actor_to_delete takes the worker group id, not a WorkerGroup object.
//   * KeyError / IndexError / AssertionError from upstream map to std::invalid_argument /
//     std::logic_error here; the errors that are part of the observable behaviour (RuntimeError,
//     ValueError) keep their classes.
//   * actor_setup_completed(worker_id) is a port-only convenience. It runs the setup-result phases of
//     update (steps 2 and 3) so that a setup the runtime reports complete becomes ready now.
//   * SPMD: the one-GPU error says how many GPU allocations the actor has, not upstream's repr of the list (the
//     port keeps GPU indices, not GpuAllocation objects). An SPMD group is given its allocations (nodes and GPU
//     indices) and no actors; the pool makes the per-GPU actors itself, as upstream's split does.
//   * SPMD: an actor with no GPU raises std::logic_error (upstream's IndexError, line 686), before the rank check.
//
// Python -> C++ mapping:
//   Task (actor_pool.py:210)        -> pipelines::streaming::Task (streaming_queue.h), the same type
//                                     the Queue port uses: task_data plus origin_node_id.
//   ray.ObjectRef                   -> ObjectHandle; the dynamic reference of a finished process_data
//                                     call is passed to ActorRuntime::get_result, and the reference of a
//                                     setup call is passed to ActorRuntime::get_setup.
//   ActorHandle (ray.actor)         -> ActorHandle, the handle ActorRuntime::create_actor returns.
//   _SlotData.object_ref            -> ObjectHandle.
//   pool actor / worker ids         -> std::string.
//   worker_group.actors (a set)     -> WorkerGroupSpec::actors (a vector, in the order the caller
//                                     creates them). Every worker group in the fixture has one actor,
//                                     so the container order is not observable there.
//   time.time()                     -> Clock, a std::function<double()> (default: wall clock).
//   RuntimeError / AssertionError   -> std::runtime_error / std::logic_error; ValueError (a num_returns
//                                     mismatch, an invalid is_significant_job_failure argument) is
//                                     std::invalid_argument.

#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "curator/third_party/cosmos_xenna/pipelines/private/resources.h"
#include "curator/third_party/cosmos_xenna/pipelines/private/streaming_queue.h"
#include "curator/third_party/cosmos_xenna/ray_utils/stage_worker.h"

namespace curator {
namespace cosmos_xenna {
namespace ray_utils {

// actor_pool.Task: the refs of one task and the node their data is on.
using Task = pipelines::streaming::Task;
// ray.ObjectRef stand-in.
using ObjectHandle = std::int64_t;
// ray.actor.ActorHandle stand-in.
using ActorHandle = std::int64_t;
// time.time(), in seconds.
using Clock = std::function<double()>;
// resources.NcclRendevousParams (master_addr, master_port).
using NcclRendevousParams = pipelines::private_::NcclRendevousParams;

// actor_pool.PoolParams (lines 224-231) and the stage.Params fields the pool reads (stage.py lines 58-82).
// Defaults are upstream's.
struct PoolParams {
    bool enable_work_stealing = false;
    double work_steal_idle_threshold_s = 1.0;
    long long max_tasks_to_poll_per_chunk = 8;
    // stage.Params.worker_max_lifetime_m (default 0): 0 disables the restart of long-running actors.
    long long worker_max_lifetime_m = 0;
    // stage.Params.worker_restart_interval_m (default 1).
    long long worker_restart_interval_m = 1;
    // stage.Params.max_setup_failure_percentage (default None). When unset, the first failed setup of an
    // actor fails the pool (RuntimeError). When set, the failure is tolerated unless
    // is_significant_job_failure says the failure rate is significant.
    bool has_max_setup_failure_percentage = false;
    double max_setup_failure_percentage = 0.0;
    // stage.Params.modify_cuda_visible_devices_env_var (stage.py line 82; specs.py 550-555). When true, each
    // actor gets CUDA_VISIBLE_DEVICES from its allocation (actor_pool.py 673 and 700-703).
    bool modify_cuda_visible_devices_env_var = true;
    // stage.Params.shape.is_spmd() (actor_pool.py line 473). An SPMD pool creates one actor per GPU of each
    // allocation, sets rank/local_rank/world_size and the rendezvous env vars, does not set CUDA_VISIBLE_DEVICES
    // (line 673), and keeps the rendezvous ports in the cluster port registry.
    bool is_spmd = false;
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
    // rank == 0 or rank is None (line 1283). A non-SPMD actor is primary. An SPMD actor is primary when rank is 0.
    bool is_primary = true;
    // GpuResources.index of each GPU in the actor's allocation (the allocation's gpus, as the pool reads them for
    // CUDA_VISIBLE_DEVICES, actor_pool.py 700-703). Set by the pool from WorkerGroupSpec::allocation_gpu_indices.
    std::vector<std::size_t> gpu_indices;
    // SPMD only (actor_pool.py lines 685-690): metadata.rank (has_rank; a non-SPMD actor has rank None),
    // metadata.world_size, metadata.local_rank (the GPU's index) and metadata.rendevous_params (has_rendezvous).
    bool has_rank = false;
    long long rank = 0;
    long long world_size = 0;
    long long local_rank = 0;
    bool has_rendezvous = false;
    NcclRendevousParams rendezvous;
};

// _WorkerGroupState (lines 292-294).
enum class WorkerGroupState { kWaitingForSetup = 0, kReady = 1 };

// The parts of resources.WorkerGroup that the scheduling logic reads: the id, the node of each
// allocation (node_id / primary_node_id, lines 309-317) and the actors of the group. An SPMD group gives its
// allocations and leaves actors empty: the pool makes one actor per GPU (add_worker_group).
struct WorkerGroupSpec {
    std::string id;
    // resources.WorkerGroup.allocations[i].node, in allocation order.
    std::vector<std::string> allocation_nodes;
    std::vector<ActorSpec> actors;
    // resources.WorkerGroup.allocations[i] GPUs: the GpuResources.index of each GPU, per allocation and parallel to
    // allocation_nodes. Empty when the caller does not place GPUs (a CPU-only group).
    std::vector<std::vector<std::size_t>> allocation_gpu_indices;
};

// _WorkerGroup (lines 297-317), scheduling view.
class WorkerGroup {
public:
    WorkerGroup(WorkerGroupSpec worker_group_spec, WorkerGroupState initial_state);

    const std::string& id() const { return id_; }
    WorkerGroupState state() const { return state_; }
    void set_state(WorkerGroupState new_state) { state_ = new_state; }
    const std::vector<ActorSpec>& actors() const { return actors_; }
    // The spec this group was built from (resources.WorkerGroup, returned by _delete_worker_group).
    WorkerGroupSpec spec() const;

    // node_id: the node when the group has exactly one allocation, else none.
    bool has_node_id() const { return allocation_nodes_.size() == 1; }
    const std::string& node_id() const { return allocation_nodes_.front(); }
    // primary_node_id: the node of the first allocation.
    bool has_primary_node_id() const { return !allocation_nodes_.empty(); }
    const std::string& primary_node_id() const { return allocation_nodes_.front(); }

private:
    std::string id_;
    std::vector<std::string> allocation_nodes_;
    std::vector<std::vector<std::size_t>> allocation_gpu_indices_;
    std::vector<ActorSpec> actors_;
    WorkerGroupState state_;
};

// _PendingNodeActor (lines 150-167), _ActorWaitingForNodeSetup (170-184) and _PendingActor (187-206): an
// actor that is being set up, with its metadata, its handle, and in the two states that wait on a Ray call
// the reference of that call (node setup in _PendingNodeActor, actor setup in _PendingActor).
struct PendingActor {
    ActorSpec spec;
    std::string worker_group_id;
    ActorHandle handle = 0;
    ObjectHandle setup_call_ref = 0;
};

// What ray.get of the dynamic reference of a finished process_data call produced: the
// TaskResultMetadata and the output data references (lines 1429-1440).
struct TaskResult {
    TaskResultMetadata metadata;
    std::vector<ObjectHandle> out_data;
};

// The Ray calls the pool makes. Implementations stand in for the actors.
class ActorRuntime {
public:
    virtual ~ActorRuntime() = default;

    // StageWorker.options(...).remote(stage_interface, params, name, metadata) (lines 716-727): starts the
    // actor named worker_id on node and returns its handle.
    virtual ActorHandle create_actor(const std::string& worker_id, const std::string& node) = 0;

    // The same creation with the actor's environment variables (actor_pool.py 696-707): CUDA_VISIBLE_DEVICES from
    // the allocation's GPU indices when the stage modifies it, and the stage's runtime_env env_vars, which take
    // precedence. The pool calls this one. A runtime that cannot set environment variables (the test doubles)
    // keeps this default and creates the actor through create_actor.
    virtual ActorHandle create_actor_with_env(const std::string& worker_id, const std::string& node,
                                              const std::map<std::string, std::string>& env_vars) {
        (void)env_vars;
        return create_actor(worker_id, node);
    }

    // ray.util.get_node_ip_address() on the node (actor_pool.py line 386). SPMD pools only. The default throws: a
    // runtime that does not place SPMD groups keeps it.
    virtual std::string get_node_ip_address(const std::string& node_id);

    // portpicker.pick_unused_port() on the node (line 388). SPMD pools only; the default throws.
    virtual long long pick_unused_port(const std::string& node_id);

    // _get_rendevous_params_for_node(node_id, already_used_ports) (lines 368-391): the node's IP address, and a
    // port picked by pick_unused_port that is not in used_ports. At most 100 picks; the 100th failure throws
    // std::runtime_error (line 391). The default is the upstream body over the two primitives above; a runtime
    // may override the whole call (for example, run it on the node).
    virtual NcclRendevousParams pick_rendezvous(const std::string& node_id, const std::set<long long>& used_ports);

    // actor.setup_on_node.remote() (line 819): the reference of the node setup call.
    virtual ObjectHandle setup_on_node(ActorHandle actor) = 0;

    // actor.setup.remote() (line 829): the reference of the actor setup call.
    virtual ObjectHandle setup(ActorHandle actor) = 0;

    // ray.get(setup reference) (lines 842 and 926): returns when the call succeeded, throws std::runtime_error
    // when the call failed. The pool calls it only for references that wait_ready reported ready.
    virtual void get_setup(ObjectHandle setup_ref) = 0;

    // actor.process_data.remote(TaskData(task.data)). Returns the reference of the call.
    virtual ObjectHandle process_data(const std::string& worker_id, const std::vector<ObjectHandle>& data_refs) = 0;

    // actor.cancel_task.remote(TaskData(task.data)) followed by ray.get: true when the actor removed
    // the queued task. An implementation may throw (ray.get rethrows an actor exception).
    virtual bool cancel_task(const std::string& worker_id, const std::vector<ObjectHandle>& data_refs) = 0;

    // ray.wait(object_refs, num_returns=len(object_refs), timeout=0): the finished references, in the order
    // the runtime reports them. Used for process_data references and for setup references.
    virtual std::vector<ObjectHandle> wait_ready(const std::vector<ObjectHandle>& object_refs) = 0;

    // ray.cancel(object_refs). Best effort, as upstream ignores its exceptions.
    virtual void cancel_object(const std::vector<ObjectHandle>& object_refs) = 0;

    // ray.get(dynamic_ref) followed by ray.get(metadata_ref): the metadata and the output references.
    virtual TaskResult get_result(ObjectHandle dynamic_ref) = 0;

    // ray.kill(actor), for any actor state (pending, node setup, waiting, or ready). Called when the pool
    // deletes an actor.
    virtual void kill(const std::string& worker_id) = 0;
};

// _ReadyActor (lines 78-148), scheduling view.
class ReadyActor {
public:
    ReadyActor(ActorSpec actor_spec, std::string group_id, std::size_t slot_count, double started_at,
               double idle_since);

    const ActorSpec& spec() const { return spec_; }
    const std::string& worker_id() const { return spec_.worker_id; }
    const std::string& worker_group_id() const { return worker_group_id_; }
    // _ReadyActor.start_time (line 872): when the actor became ready.
    double start_time() const { return start_time_; }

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
    std::string worker_group_id_;
    std::deque<Slot> slots_;
    double start_time_;
    bool has_idle_time_;
    double idle_time_;
};

// is_significant_job_failure (lines 242-289): the one-sided binomial test of the setup failure rate.
// Throws std::invalid_argument (ValueError upstream) for the arguments upstream rejects. The binomial
// coefficients are exact (as math.comb), which needs total_attempts below 2^32; larger counts throw
// std::out_of_range, a limit upstream does not have.
bool is_significant_job_failure(long long total_attempts, long long failed_attempts, double failure_threshold,
                                double confidence_level = 0.95);

// Observer of the worker groups a pool adds and deletes. Upstream makes WorkerAllocator.add_worker in
// _add_worker_group (line 787) and WorkerAllocator.remove_worker in _delete_worker_group (line 1108); the port
// calls these methods at the same points, so the owner of the allocator can make the same calls. The pool does
// not hold the allocator itself.
class WorkerGroupObserver {
public:
    virtual ~WorkerGroupObserver() = default;
    // Called before the group's actors are created (upstream: allocator.add_worker(worker)). A throw leaves the
    // pool unchanged, as upstream's exception does.
    virtual void on_worker_group_added(const WorkerGroupSpec& spec) = 0;
    // Called before the group's actors are deleted (upstream: allocator.remove_worker(worker_group_id)).
    virtual void on_worker_group_removed(const std::string& worker_group_id) = 0;
};

// _NodePortRegistry (actor_pool.py lines 320-346): the rendezvous ports used on one node, and the worker group
// that registered each. Ports are released per worker group, as upstream does.
class NodePortRegistry {
public:
    // register_port (lines 327-331): the port's owner is replaced, and the group's set gains the port.
    void register_port(long long port, const std::string& owned_worker_group_id);
    // clear_port (lines 333-338): removes every port the group registered, even one another group now owns.
    void clear_port(const std::string& owned_worker_group_id);
    // get_used_ports (lines 340-342).
    std::set<long long> get_used_ports() const;
    // is_empty (lines 344-346).
    bool is_empty() const { return port_registry_.empty(); }

private:
    std::map<long long, std::string> port_registry_;  // port -> owned_worker_group_id
    std::map<std::string, std::set<long long>> worker_group_to_ports_;
};

// ClusterPortRegistry (lines 349-364): the rendezvous ports of every node, shared by the pools of one cluster.
class ClusterPortRegistry {
public:
    // register_port (lines 353-354). Creates the node's entry, as the defaultdict does.
    void register_port(const std::string& node_id, const std::string& owned_worker_group_id, long long port);
    // clear_port (lines 356-358): does nothing for a node without an entry.
    void clear_port(const std::string& node_id, const std::string& owned_worker_group_id);
    // get_used_ports_for_node (lines 360-364): an empty set for a node without an entry (no entry is created).
    std::set<long long> get_used_ports_for_node(const std::string& node_id) const;

    // The per-node registries, by node id (diagnostics and tests).
    const std::map<std::string, NodePortRegistry>& nodes() const { return port_registry_; }

private:
    std::map<std::string, NodePortRegistry> port_registry_;
};

// The scheduling part of ActorPool. See the header comment for the boundary.
class ActorPool {
public:
    ActorPool(std::string pool_name, std::size_t slot_count, std::size_t stage_batch_size, PoolParams params,
              ActorRuntime& runtime, Clock clock = Clock());

    const std::string& name() const { return name_; }
    std::size_t slots_per_actor() const { return slots_per_actor_; }

    // The cluster port registry (_cluster_port_registry, line 446). A pool starts with its own registry; pools of
    // one cluster share one by passing the same pointer. Only SPMD pools use it.
    void set_cluster_port_registry(std::shared_ptr<ClusterPortRegistry> registry);
    const ClusterPortRegistry& cluster_port_registry() const { return *cluster_port_registry_; }
    // params.is_spmd (actor_pool.py line 473): the pool makes one actor per GPU of each worker group.
    bool is_spmd() const { return params_.is_spmd; }

    // Lines 543-586.
    std::size_t num_used_slots() const;
    std::size_t num_empty_slots() const;
    bool has_work_or_completed() const;
    std::size_t num_ready_actors() const { return ready_actors_.size(); }
    // num_pending_actors (lines 562-569): actors in the pending, node-setup or waiting states.
    std::size_t num_pending_actors() const;
    // num_actors (lines 579-582): ready plus pending.
    std::size_t num_actors() const;
    std::size_t num_running_actors() const;
    std::size_t num_idle_actors() const;

    long long num_null_tasks() const { return num_null_tasks_; }
    long long num_completed_tasks() const { return num_completed_tasks_; }
    long long num_dynamically_spawned_tasks() const { return num_dynamically_spawned_tasks_; }
    // _num_actors_tried_to_start / _num_actors_failed_to_start (lines 492-493).
    long long num_actors_tried_to_start() const { return num_actors_tried_to_start_; }
    long long num_actors_failed_to_start() const { return num_actors_failed_to_start_; }

    // The task queue in order (read-only view).
    const std::deque<Task>& task_queue() const { return task_queue_; }
    // completed_tasks (lines 550-552).
    const std::deque<Task>& completed_tasks() const { return completed_tasks_; }
    // The head of the completed task queue; false when it is empty.
    bool pop_completed_task(Task* out);
    // _task_result_metadatas, oldest first.
    const std::deque<TaskResultMetadata>& task_result_metadatas() const { return task_result_metadatas_; }
    // task_extra_data cleared after it was read (streaming.py line 684 pops every element). Throws nothing.
    void clear_task_result_metadatas();
    // Observer for the worker groups the pool adds and deletes; null (the default) reports nothing. The pool does
    // not own the observer, and it must outlive the pool or be reset to null first.
    void set_worker_group_observer(WorkerGroupObserver* observer) { worker_group_observer_ = observer; }

    // Read-only views of the setup state, in the containers' order (diagnostics and tests).
    // _pending_node_actors: node -> the actor running setup_on_node (insertion order).
    const std::vector<std::pair<std::string, PendingActor>>& pending_node_actors() const {
        return pending_node_actors_;
    }
    // _pending_actors: worker id -> the actor running setup (insertion order).
    const std::vector<PendingActor>& pending_actors() const { return pending_actors_; }
    // _actors_waiting_for_node_setup: node -> the actors waiting for its setup_on_node (insertion order).
    const std::vector<std::pair<std::string, std::vector<PendingActor>>>& actors_waiting_for_node_setup() const {
        return actors_waiting_for_node_setup_;
    }
    // _nodes_with_completed_setups (line 461).
    const std::set<std::string>& nodes_with_completed_setups() const { return nodes_with_completed_setups_; }
    // _worker_groups_to_create and _worker_groups_to_delete (lines 474-475), front to back.
    const std::deque<WorkerGroupSpec>& worker_groups_to_create() const { return worker_groups_to_create_; }
    const std::deque<std::string>& worker_groups_to_delete() const { return worker_groups_to_delete_; }

    // lines 633-636: lowering the slot count throws std::runtime_error.
    void set_num_slots_per_actor(std::size_t target);
    // lines 638-641.
    void maybe_increase_slots_per_actor(std::size_t target);
    // lines 643-644.
    void add_task(const Task& task);
    // lines 646-647.
    bool has_free_slots() const;

    // add_actor_to_delete (lines 627-628). Takes the worker group id.
    void add_actor_to_delete(const std::string& worker_group_id);
    // add_actor_to_create (lines 630-631). The group is created by the next update (adjust_actors).
    void add_actor_to_create(const WorkerGroupSpec& spec);

    // _add_worker_group (lines 779-805). Non-SPMD: starts one actor per spec actor on the group's allocation node,
    // through create_actor_for_worker_group. Throws std::invalid_argument for an empty group or a duplicate id, and
    // std::logic_error when the group does not have exactly one allocation (upstream's assert, line 803).
    // SPMD (params.is_spmd): the group's allocations are split per GPU (split_allocation_per_gpu); the group's
    // rendezvous is found first (lines 780-781) and each split becomes one actor, with rank = the split's index and
    // world_size = the number of splits (lines 787-800). The spec gives allocations only: a non-empty actors list
    // throws std::invalid_argument. An SPMD group with no GPU has no actors (as upstream).
    void add_worker_group(const WorkerGroupSpec& spec);

    // _create_actor_for_worker_group (lines 659-740). Generates the worker id when the spec leaves it empty. The
    // actor's node and GPU indices are its allocation; the SPMD fields (has_rank, rank, world_size, local_rank,
    // rendezvous) must be set for an SPMD pool, as add_worker_group sets them. The actor is pending afterwards. A
    // non-SPMD pool gets CUDA_VISIBLE_DEVICES from the GPU indices (lines 700-703); an SPMD pool does not (line 673).
    // The replay calls it directly for the allocation with two GPUs that the SPMD split never produces: it throws
    // std::runtime_error ("exactly one GPU", lines 691-694) after the worker id is made, as upstream does.
    void create_actor_for_worker_group(const std::string& worker_group_id, ActorSpec* actor);

    // The setup-result phases of update (steps 2 and 3): check_pending_node_setup_actors (961-979) and
    // move_pending_actors_to_ready (898-919). Public so that the replay can run them after the runtime has
    // reported a setup complete.
    void check_pending_node_setup_actors();
    void move_pending_actors_to_ready();

    // actor_setup_completed(worker_id): a port-only convenience (not in upstream). Throws
    // std::invalid_argument when no actor of the pool has that id. Otherwise it runs
    // check_pending_node_setup_actors and move_pending_actors_to_ready, so a setup the runtime reports
    // complete becomes ready now. Calling it again is harmless.
    void actor_setup_completed(const std::string& worker_id);

    // _delete_worker_group (lines 1102-1114): deletes the group whatever the state of its actors and
    // returns its spec. Tasks in the ready actors' slots go back to the head of the task queue, in slot
    // order (lines 1145-1152). Throws std::invalid_argument for an unknown group (upstream KeyError).
    WorkerGroupSpec delete_worker_group(const std::string& worker_group_id);
    // delete_worker_groups (lines 1218-1221): applies the queued deletions, last queued first.
    void delete_worker_groups();
    // _adjust_actors (lines 1223-1231): the queued deletions, then the queued creations, last queued first.
    void adjust_actors();
    // _maybe_restart_long_running_actor (lines 981-1023).
    void maybe_restart_long_running_actor();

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
    // update (1470-1494): resize slots, check node setups, move pending actors to ready, adjust actors,
    // restart long-running actors, process completed tasks, schedule, and work stealing with a second
    // schedule when enabled.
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
    std::string make_actor_id();
    bool has_actor(const std::string& worker_id) const;
    bool has_pending_node_actor(const std::string& node) const;

    // _find_rendevous_params_for_worker_group (lines 747-777): the group's first allocation node, the ports the
    // registry holds for it, a rendezvous from the runtime, and the port registered for the group.
    NcclRendevousParams find_rendezvous_params_for_worker_group(const WorkerGroupSpec& spec);
    // The SPMD branch of _add_worker_group (lines 779-800). See add_worker_group.
    void add_spmd_worker_group(const WorkerGroupSpec& spec);
    // _add_actor_to_waiting_list (807-814).
    void add_actor_to_waiting_list(const PendingActor& actor);
    // _add_node_setup_actor (816-824).
    void add_node_setup_actor(PendingActor actor);
    // _add_pending_actor (826-835).
    void add_pending_actor(PendingActor actor);
    // _move_pending_actor_to_ready_or_handle_failure (837-881).
    void move_pending_actor_to_ready_or_handle_failure(const std::string& actor_id);
    // _move_worker_group_to_ready_if_all_actors_ready (883-896).
    void move_worker_group_to_ready_if_all_actors_ready(const std::string& worker_group_id);
    // _move_pending_node_actor_to_pending (921-959).
    void move_pending_node_actor_to_pending(const std::string& node_id);
    // _maybe_restart_long_running_actor's deletion is _delete_worker_group above; _delete_actor (1116-1127).
    void delete_actor(const std::string& worker_id);
    // _try_delete_pending_actor (1129-1138).
    bool try_delete_pending_actor(const std::string& worker_id);
    // _try_delete_ready_actor (1140-1155).
    bool try_delete_ready_actor(const std::string& worker_id);
    // _try_delete_node_setup_actor (1157-1188).
    bool try_delete_node_setup_actor(const std::string& worker_id);
    // _try_delete_waiting_for_node_setup_actor (1190-1216).
    bool try_delete_waiting_for_node_setup_actor(const std::string& worker_id);

    std::string name_;
    std::size_t slots_per_actor_;
    std::size_t stage_batch_size_;
    PoolParams params_;
    ActorRuntime& runtime_;
    Clock clock_;

    std::vector<WorkerGroup> worker_groups_;
    std::vector<ReadyActor> ready_actors_;
    std::vector<std::pair<std::string, PendingActor>> pending_node_actors_;
    std::vector<PendingActor> pending_actors_;
    std::vector<std::pair<std::string, std::vector<PendingActor>>> actors_waiting_for_node_setup_;
    std::set<std::string> nodes_with_completed_setups_;
    std::deque<WorkerGroupSpec> worker_groups_to_create_;
    std::deque<std::string> worker_groups_to_delete_;
    std::deque<Task> task_queue_;
    std::deque<Task> completed_tasks_;

    long long num_null_tasks_;
    long long num_completed_tasks_;
    long long num_dynamically_spawned_tasks_;
    std::deque<TaskResultMetadata> task_result_metadatas_;
    long long num_actors_tried_to_start_;
    long long num_actors_failed_to_start_;
    long long created_actor_count_;
    double last_actor_restart_time_;
    WorkerGroupObserver* worker_group_observer_;
    std::shared_ptr<ClusterPortRegistry> cluster_port_registry_;
};

}  // namespace ray_utils
}  // namespace cosmos_xenna
}  // namespace curator

#endif  // CURATOR_THIRD_PARTY_COSMOS_XENNA_RAY_UTILS_ACTOR_POOL_H
