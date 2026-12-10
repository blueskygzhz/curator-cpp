#ifndef CURATOR_RAY_API_RAY_ACTOR_RUNTIME_H
#define CURATOR_RAY_API_RAY_ACTOR_RUNTIME_H

// RayActorRuntime: the cosmos_xenna ActorRuntime (third_party/cosmos_xenna/ray_utils/actor_pool.h) on the
// Ray C++ API. The streaming loop (pipelines/private/streaming_loop.h) drives the actor pools through this
// interface; this class makes the Ray calls the pools ask for:
//   create_actor        -> ray::Actor(StageActor::FactoryCreate)...Remote(class, config, retry), one actor per
//                          pool worker id, named after the id.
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
// Sorting the last stage's outputs by key gives the input order whatever order the actors finish in.
//
// Not supported by the Ray C++ API, so not done here: ray.cancel (work stealing is off by default, so the pools
// never ask for it), node placement (the actor is placed by Ray; the node argument is not used), and GPUs (the
// driver rejects GPU stages before the loop starts).

#include <ray/api.h>

#include <cstddef>
#include <cstdint>
#include <map>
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
    bool has_runtime_env = false;
    ray::RuntimeEnv runtime_env;
    // Concurrent calls per actor (the pool's slots_per_actor).
    long long max_concurrency = 1;
    // Records per call: a task's input is cut into chunks of this many records, one call each.
    long long batch_size = 1;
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
    RayActorRuntime(std::vector<RayStageActorSpec> stages, double stall_timeout_s, ActorDeathPolicy actor_death);
    // Kills every actor that is still alive.
    ~RayActorRuntime() override;

    RayActorRuntime(const RayActorRuntime&) = delete;
    RayActorRuntime& operator=(const RayActorRuntime&) = delete;

    // ray.put of one sample (JSONL text) with its ordering key. The handle is what the loop is given as input.
    cosmos_xenna::ray_utils::ObjectHandle put_sample(std::vector<std::size_t> key, std::string text);
    // Text and key of a sample handle. Throws std::out_of_range for a handle that is not a live sample.
    const std::string& sample_text(cosmos_xenna::ray_utils::ObjectHandle handle) const;
    const std::vector<std::size_t>& sample_key(cosmos_xenna::ray_utils::ObjectHandle handle) const;

    // Counts per stage, in the order of the stage specs.
    const std::vector<RayStageCounters>& counters() const { return counters_; }

    // cosmos_xenna::ray_utils::ActorRuntime.
    cosmos_xenna::ray_utils::ActorHandle create_actor(const std::string& worker_id, const std::string& node) override;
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
        std::string text;
    };

    // One StageActor call: a ProcessBatch of one chunk, or the Init of setup.
    struct Call {
        bool is_init = false;
        std::size_t stage = 0;
        std::string worker_id;
        // The chunk, kept until the call finishes, so it can be resubmitted.
        std::string input;
        std::vector<std::size_t> key;
        ray::ObjectRef<std::string> ref;
        long long generation = 0;
        int attempts = 0;
        double submitted_s = 0.0;
        bool done = false;
        // Init: "" on success, "ERR\n<message>" on failure. ProcessBatch: its return value.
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
    };

    static constexpr int kMaxCallRetries = 2;

    // Why a call was lost: its Get raised RayActorException (the actor died), no result came within
    // stall_timeout_s, or its Get raised another error.
    enum class LossKind { kActorDied, kStalled, kError };

    double now() const;
    ObjectHandle new_handle();
    std::size_t stage_of_worker(const std::string& worker_id) const;
    ray::ActorHandle<StageActor> spawn(std::size_t stage, const std::string& worker_id, long long generation);
    void replace_actor(const std::string& worker_id);
    ObjectHandle submit_chunk(Task* task, const std::string& worker_id, std::size_t stage, std::string input,
                              std::vector<std::size_t> key);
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
    ObjectHandle next_handle_ = 1;
    std::map<ObjectHandle, Sample> samples_;
    std::map<ObjectHandle, Call> calls_;
    std::map<ObjectHandle, Task> tasks_;
    std::map<std::string, Actor> actors_;
    std::map<ObjectHandle, std::string> actor_workers_;
};

}  // namespace curator

#endif
