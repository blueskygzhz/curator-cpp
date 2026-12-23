#ifndef CURATOR_RAY_API_RAY_ACTOR_RUNTIME_H
#define CURATOR_RAY_API_RAY_ACTOR_RUNTIME_H

// RayActorRuntime: the cosmos_xenna ActorRuntime (third_party/cosmos_xenna/ray_utils/actor_pool.h) on the
// Ray C++ API. The streaming loop (pipelines/private/streaming_loop.h) drives the actor pools through this
// interface; this class makes the Ray calls the pools ask for:
//   create_actor(_with_env) -> ray::Actor(StageActor::FactoryCreate)...Remote(class, config, retry), one actor per
//                          pool worker id, named after the id. The actor's runtime env carries the pool's env_vars
//                          (CUDA_VISIBLE_DEVICES, actor_pool.py 700-703) with the stage's runtime_env env_vars on top.
//                          Placement and GPUs: see "Placement and GPUs" below.
//   setup_on_node/setup -> StageActor::Init (the same one-time hooks the actor-pool path runs on first use;
//                          Init is idempotent, so the second call returns at once).
//   get_setup           -> ray::Get of the Init call; a non-empty result is a setup failure.
//   process_data        -> StageActor::ProcessBatch calls on the actor, one per chunk of the task's input
//                          (the stage's batch_size). A barrier stage gets its whole input in one call.
//   wait_ready          -> ray::Wait(timeout 0) over the calls of the given references.
//   get_result          -> ray::Get of each call; the outputs become samples, in input order.
//   kill / cancel_*     -> ray::Kill of the actor; cancel_task reports that nothing was removed (no stealing),
//                          cancel_object does nothing (the Ray C++ API has no ray.cancel).
//
// Failure handling (ActorDeathPolicy, include/curator/backends/ray.h). A call whose actor died (its Get raises
// ray::internal::RayActorException), or that has no result within stall_timeout_s, is:
//   kFail (default, upstream): the error is thrown out of the runtime call that noticed it, so it leaves the
//     streaming loop's update() and the run fails. Upstream's _process_completed_task (actor_pool.py 1422-1460)
//     has no try/except around ray.get; see actor_pool.cc process_completed_task and ray_actor_runtime.cc lose_call.
//   kRetry (non-upstream): resubmitted to a replacement actor (the same worker id, a new generation) up to
//     kMaxCallRetries times; after that it fails.
// A setup call lost to its actor is a setup failure (get_setup throws; the pool applies
// max_setup_failure_percentage). A stage failure ("ERR") fails the run unless the stage ignores failures;
// "ERRRESTART" drops the chunk and asks the pool to replace the worker.
//
// Samples: the loop's references stand for JSONL texts (samples). Each sample has a key (a vector of
// indices) that orders it in the run: input partition i has key {i}; output chunk j of sample k has key k + {j}.
// A call with N > 1 input tasks processes each task separately and each output keeps its own input's key
// (input_keys[i] + {0}), matching upstream's default process_batch (one output task per input task).
// Sorting the last stage's outputs by key gives the input order whatever order the actors finish in.
//
// Placement and GPUs, against upstream actor_pool.py 659-740:
//   * Node affinity (upstream 716-727: NodeAffinitySchedulingStrategy(node_id, soft=False)). The Ray C++ API has no
//     affinity strategy, but every Ray node has the resource "node:<ip>" (value 1.0; ray/_private/
//     resource_and_label_spec.py 249). An actor that requests SetResource("node:<ip>", 0.001) can only run on that node,
//     the same hard pin. The allocation's node is a Ray node id of the cluster (cluster_nodes, read from the dashboard
//     by the driver; cluster_cpus.h node_pin_for). The pin is set in spawn, so a replacement actor (replace_actor) is
//     pinned to the same node. An allocation node that is not a Ray node is an error, not a silent placement.
//     With virtual nodes (cluster_nodes empty: --num-nodes, --cluster-cpus or --cluster-gpus given) no actor is pinned:
//     Ray places it, and a one-time note says so on stderr. The driver refuses GPU stages on virtual nodes before the
//     run (ray.cc), since their GPU indices would name GPUs of whichever node Ray picked.
//   * CUDA_VISIBLE_DEVICES (upstream 673 and 700-703): the pool computes it from the allocation's GPU indices and
//     RayActorRuntime puts it in the actor's runtime env. On the real nodes the indices are the GPUs of the node the
//     actor is pinned to (the dashboard's GPU list, cluster_cpus.h gpu_indices). A CPU actor gets "". The Ray driver
//     sets RAY_EXPERIMENTAL_NOSET_CUDA_VISIBLE_DEVICES=1 for the job (ray.cc init), which upstream requires
//     (stage_worker.py 380-430 raises without it). The Python "no GPUs visible" check of stage_worker.py has no
//     counterpart here: the C++ StageActor does not run it.
//   * SPMD stages (RayStageActorSpec::is_spmd; upstream is_spmd, actor_pool.py 659-707): one actor per GPU of each
//     worker group, pinned to the node of its split as above, with one GPU (SetResource("GPU", 1)) in place of the
//     stage's GPUs. The pool's environment is the rendezvous one (RANK, WORLD_SIZE, LOCAL_RANK, MASTER_ADDR,
//     MASTER_PORT) and no CUDA_VISIBLE_DEVICES, as upstream (line 673); create_actor_with_env checks both. An SPMD
//     stage needs real nodes: the rendezvous and the ranks name the nodes, so virtual nodes are refused.
//   * The rendezvous (upstream _get_rendevous_params_for_node, actor_pool.py 368-391): pick_rendezvous runs
//     PickRendezvousPort (rendezvous_port.h) as a Ray task pinned to the node with the same node:<ip> resource as
//     the actors. The address is the node's IP from the driver's node list (the C++ Ray API has no IP query).
//     The task's CPU is the Ray default for a task (1 CPU; the C++ API cannot request 0), where upstream's task
//     is also 1 CPU; upstream's actors request num_cpus=0 and this port's actors reserve their stage's CPUs, so a
//     node with every CPU reserved may hold the pick until one is free (not verified on a cluster).
//   * num_cpus (upstream 716-727 passes num_cpus=0): not aligned. The actor here requests its stage's CPUs as a Ray
//     resource (SetResource("CPU")), as the scheduler's accounting has always done in this port.
// Not supported by the Ray C++ API, so not done here: ray.cancel (work stealing is off by default, so the pools
// never ask for it).

#include <ray/api.h>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <set>
#include <string>
#include <vector>

#include "curator/backends/ray.h"
#include "curator/third_party/cosmos_xenna/ray_utils/actor_pool.h"
#include "stage_actor.h"

namespace curator {

// What the runtime needs to start the actors of one stage.
struct RayStageActorSpec {
    // The pool's name. The pool names its workers "<pool_name>-<n>", which is how an actor finds its stage.
    std::string pool_name;
    std::string class_name;
    std::string config_json;
    std::string retry_config_json;
    // Resources of one actor (the scheduler's per-worker requirement, the same value).
    double cpus = 1.0;
    double gpus = 0.0;
    // An SPMD stage (StagePlan resources is_spmd): each actor takes one GPU, not `gpus`; see the header comment.
    bool is_spmd = false;
    bool has_runtime_env = false;
    ray::RuntimeEnv runtime_env;
    // Concurrent calls per actor (the pool's slots_per_actor).
    long long max_concurrency = 1;
    // A barrier stage receives all of its input in one call (ExactDuplicates).
    bool barrier = false;
    bool ignore_failures = false;
};

// Per-stage counts, read after the run.
struct RayStageCounters {
    long long actors_created = 0;
    long long actor_restarts = 0;
    long long tasks = 0;
    long long calls = 0;
    long long outputs = 0;
    long long failures = 0;
    long long lost_calls = 0;
    long long worker_restarts = 0;
};

class RayActorRuntime : public cosmos_xenna::ray_utils::ActorRuntime {
public:
    // stall_timeout_s: a call with no result after this long counts as lost (see the header comment).
    // actor_death: what a lost call does (see ActorDeathPolicy).
    // cluster_nodes: the Ray nodes an actor's allocation node must name (see "Placement and GPUs"); empty means virtual
    // nodes, and no actor is pinned.
    RayActorRuntime(std::vector<RayStageActorSpec> stages, double stall_timeout_s, ActorDeathPolicy actor_death,
                    std::vector<ClusterNode> cluster_nodes = std::vector<ClusterNode>());
    // Kills every actor that is still alive.
    ~RayActorRuntime() override;

    RayActorRuntime(const RayActorRuntime&) = delete;
    RayActorRuntime& operator=(const RayActorRuntime&) = delete;

    // ray.put of one sample (JSONL text) with its ordering key. The handle is what the loop is given as input.
    cosmos_xenna::ray_utils::ObjectHandle put_sample(std::vector<std::size_t> key, std::string text);
    // A loop input whose text is not read yet (upstream: the input is a file group task, and the reader stage reads
    // it). load produces the text; it runs when the first stage takes the input (materialize_input), so a partition
    // that is never taken (a completed one on resume) is never read. Counted in root_finished like put_sample.
    cosmos_xenna::ray_utils::ObjectHandle register_input(std::vector<std::size_t> key,
                                                         std::function<std::string()> load);
    // ray.put of a registered input's text (load() runs here). A no-op for a sample that is already in the object store.
    // Throws whatever load throws (the run fails, as for any stage input that cannot be read).
    void materialize_input(cosmos_xenna::ray_utils::ObjectHandle handle);
    // Text and key of a sample handle. Throws std::out_of_range for a handle that is not a live sample.
    // sample_text Gets the sample's object: the driver reads a payload only at the sink (final output / serving
    // result), never for an intermediate stage output.
    std::string sample_text(cosmos_xenna::ray_utils::ObjectHandle handle) const;
    const std::vector<std::size_t>& sample_key(cosmos_xenna::ray_utils::ObjectHandle handle) const;

    // Counts per stage, in the order of the stage specs.
    const std::vector<RayStageCounters>& counters() const { return counters_; }

    // Per-batch progress. The root of a sample is the first component of its key: the index of the input batch it
    // descends from (every stage output extends the key of its input, see process_data). A root is finished when no
    // sample of it is still waiting for a later stage, so its final outputs cannot change any more. A root is failed
    // when a stage failed one of its calls (only possible with ignore_failures, otherwise the run throws).
    bool root_finished(std::size_t root) const;
    bool root_failed(std::size_t root) const;
    // The final-stage samples of a root, in key order (empty when every record of the root was filtered out).
    std::vector<cosmos_xenna::ray_utils::ObjectHandle> root_outputs(std::size_t root) const;

    // cosmos_xenna::ray_utils::ActorRuntime.
    cosmos_xenna::ray_utils::ActorHandle create_actor(const std::string& worker_id, const std::string& node) override;
    // Pins the actor to `node` when the runtime has cluster nodes, and throws when `node` is not one of them (see the
    // header comment). With virtual nodes the actor is not pinned.
    cosmos_xenna::ray_utils::ActorHandle create_actor_with_env(
        const std::string& worker_id, const std::string& node,
        const std::map<std::string, std::string>& env_vars) override;
    // _get_rendevous_params_for_node (actor_pool.py 368-391) on the node: see the header comment. Throws when the node is
    // not a Ray node (or the cluster nodes are virtual), when the remote pick fails, or when the picked port is in
    // used_ports. Nothing is picked locally: a port of another machine is never returned for the node.
    cosmos_xenna::ray_utils::NcclRendevousParams pick_rendezvous(
        const std::string& node_id, const std::set<long long>& used_ports) override;
    cosmos_xenna::ray_utils::ObjectHandle setup_on_node(cosmos_xenna::ray_utils::ActorHandle actor) override;
    cosmos_xenna::ray_utils::ObjectHandle setup(cosmos_xenna::ray_utils::ActorHandle actor) override;
    void get_setup(cosmos_xenna::ray_utils::ObjectHandle setup_ref) override;
    cosmos_xenna::ray_utils::ObjectHandle process_data(const std::string& worker_id,
                                                       const std::vector<cosmos_xenna::ray_utils::ObjectHandle>& data_refs) override;
    bool cancel_task(const std::string& worker_id,
                     const std::vector<cosmos_xenna::ray_utils::ObjectHandle>& data_refs) override;
    std::vector<cosmos_xenna::ray_utils::ObjectHandle> wait_ready(
        const std::vector<cosmos_xenna::ray_utils::ObjectHandle>& object_refs) override;
    void cancel_object(const std::vector<cosmos_xenna::ray_utils::ObjectHandle>& object_refs) override;
    cosmos_xenna::ray_utils::TaskResult get_result(cosmos_xenna::ray_utils::ObjectHandle dynamic_ref) override;
    void kill(const std::string& worker_id) override;

private:
    using ObjectHandle = cosmos_xenna::ray_utils::ObjectHandle;

    struct Sample {
        std::vector<std::size_t> key;
        // The sample's JSONL text ("OK\n<jsonl>") lives in the Ray object store; the driver holds only the ref.
        ray::ObjectRef<std::string> ref;
        // Set while the input is registered but not yet in the object store (register_input); cleared by
        // materialize_input.
        std::function<std::string()> load;
    };

    // One StageActor call: a ProcessBatchN of N upstream refs, or the Init of setup.
    struct Call {
        bool is_init = false;
        std::size_t stage = 0;
        std::string worker_id;
        // The input refs, kept until the call finishes so the same refs can be resubmitted (upstream requeue).
        std::vector<ray::ObjectRef<std::string>> input_refs;
        // Key of the call's single output (N = 1) or of each input's output (N > 1: one per input task,
        // as upstream's default process_batch maps process() over the input tasks).
        std::vector<std::size_t> key;
        // Ordering key of each input sample, parallel to input_refs.
        std::vector<std::vector<std::size_t>> input_keys;
        // Per-input outputs of an N > 1 call ("OKM\n" framing), in input order.
        std::vector<std::string> multi_outputs;
        ray::ObjectRef<std::string> ref;
        // Small status of ref, read on the producer actor (StageActor::StatusOf): "OK\n" / "ERR\n..." /
        // "ERRRESTART\n...". The driver never Gets the payload of an intermediate output.
        ray::ObjectRef<std::string> status_ref;
        bool status_issued = false;
        long long generation = 0;
        int attempts = 0;
        double submitted_s = 0.0;
        bool done = false;
        // Init: "" on success, "ERR\n<message>" on failure. Else: the status returned by StatusOf.
        std::string result;
    };

    // One process_data call: the calls of its chunks and the samples it consumes.
    struct Task {
        std::size_t stage = 0;
        std::string worker_id;
        std::vector<ObjectHandle> inputs;
        std::vector<ObjectHandle> calls;
        double started_s = 0.0;
    };

    struct Actor {
        std::size_t stage = 0;
        long long generation = 0;
        ray::ActorHandle<StageActor> handle;
        // The pool's env_vars for the actor, kept so a replacement starts with the same environment.
        std::map<std::string, std::string> env_vars;
        // The allocation's node, kept so a replacement is pinned to the same node.
        std::string node;
    };

    static constexpr int kMaxCallRetries = 2;

    // Why a call was lost: its Get raised RayActorException (the actor died), no result came within
    // stall_timeout_s, or its Get raised another error.
    enum class LossKind { kActorDied, kStalled, kError };

    double now() const;
    ObjectHandle new_handle();
    std::size_t stage_of_worker(const std::string& worker_id) const;
    ray::ActorHandle<StageActor> spawn(std::size_t stage, const std::string& worker_id, long long generation,
                                       const std::map<std::string, std::string>& env_vars, const std::string& node);
    void replace_actor(const std::string& worker_id);
    ObjectHandle submit_chunk(Task* task, const std::string& worker_id, std::size_t stage,
                              std::vector<ray::ObjectRef<std::string>> input_refs, std::vector<std::size_t> key,
                              std::vector<std::vector<std::size_t>> input_keys = {});
    // Issues the ProcessBatchN (or Init) call of a Call on the current generation of its worker.
    void issue_call(Call& call);
    void refresh(const std::vector<ObjectHandle>& call_handles);
    void finish_call(ObjectHandle call_handle);
    // kFail: throws. kRetry: resubmits the call, or fails it after kMaxCallRetries.
    void lose_call(ObjectHandle call_handle, LossKind kind, const std::string& detail);
    bool task_done(const Task& task) const;
    std::vector<ObjectHandle> pending_calls(const std::vector<ObjectHandle>& call_handles) const;

    std::vector<RayStageActorSpec> stages_;
    double stall_timeout_s_;
    ActorDeathPolicy actor_death_;
    std::vector<RayStageCounters> counters_;
    // The Ray nodes actors are pinned to; empty for virtual nodes.
    std::vector<ClusterNode> cluster_nodes_;
    ObjectHandle next_handle_ = 1;
    std::map<ObjectHandle, Sample> samples_;
    // Samples that a later stage will still consume, counted per root (see root_finished). Final-stage outputs are
    // not counted: nothing consumes them, they are the run's result.
    std::map<std::size_t, std::size_t> pending_by_root_;
    std::set<std::size_t> failed_roots_;
    std::map<std::size_t, std::vector<ObjectHandle>> outputs_by_root_;
    std::map<ObjectHandle, Call> calls_;
    std::map<ObjectHandle, Task> tasks_;
    std::map<std::string, Actor> actors_;
    std::map<ObjectHandle, std::string> actor_workers_;
    // The one-time stderr note that actors are placed by Ray, not on their node, with virtual nodes (see create_actor_with_env).
    bool node_note_printed_ = false;
};

}  // namespace curator

#endif
