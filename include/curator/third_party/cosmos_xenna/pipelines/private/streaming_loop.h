#ifndef CURATOR_THIRD_PARTY_COSMOS_XENNA_PIPELINES_PRIVATE_STREAMING_LOOP_H
#define CURATOR_THIRD_PARTY_COSMOS_XENNA_PIPELINES_PRIVATE_STREAMING_LOOP_H

// Port of the main loop of upstream cosmos-xenna v0.2.0 cosmos_xenna/pipelines/private/streaming.py:
//   run_pipeline (lines 589-832), with _verify_enough_resources (lines 385-419), the two timing helpers the loop
//   uses (cosmos_xenna/utils/timing.py: RateLimitChecker, RateLimiter), and the pool wrapper that makes the
//   calls upstream makes on the shared WorkerAllocator (ActorPool._add_worker_group, _delete_worker_group and
//   stop).
// The replay is tests/cosmos_xenna_pipeline_loop_test.cc, which runs tests/fixtures/cosmos_pipeline_loop_fixture.txt
// round by round. The fixture comes from tools/fixtures/cosmos_pipeline_loop/gen_fixture.py, which runs the
// upstream run_pipeline with a fake Ray side and a simulated clock.
//
// Loop body, in upstream order (streaming.py line numbers in brackets):
//   apply_autoscale_result_if_ready [662] -> delete_worker_groups of the unfinished stages [667] -> update of the
//   unfinished stages [672] -> start_autoscale_calculation when the rate checker allows it [679] -> pop the
//   task metadata of every pool [684] -> add_measurements [695] -> add tasks from the last stage backwards,
//   collecting completed tasks and filling each pool up to max_queued [714-793] -> finish check, stages in
//   order [798-814] -> stop when all stages are done [817] -> rate_limiter.sleep() [821] -> the round hook.
//
// Python -> C++ mapping:
//   ray.put(x)                    -> LoopHooks::put (ObjectHandle -> ObjectHandle). Identity when not set.
//   ray.get(refs)                 -> the result holds the ObjectHandles that upstream passes to ray.get; the caller
//                                    resolves them.
//   ray.kill / ray.cancel / ...    -> the ActorRuntime the pools use (see actor_pool.h).
//   time.time()                   -> LoopHooks::clock, shared by the pools, the autoscaler and the rate limiters.
//                                    Default: a monotonic clock (std::chrono::steady_clock), so a wall-clock step
//                                    cannot change the rate limits. The results depend only on differences of
//                                    clock readings, except the timestamps the pools store.
//   time.sleep(s)                 -> LoopHooks::sleep. Default: std::this_thread::sleep_for.
//   ThreadPoolExecutor.submit     -> LoopHooks::executor (the autoscaler's Executor). Default: runs the job at once.
//   random (module-level RNG)     -> PyRandom&, shared by every queue as upstream shares the module RNG.
//   WorkerAllocator.make(...)     -> the caller passes the allocator (it outlives the call); upstream builds it here.
//   ClusterPortRegistry           -> not used: only SPMD pools use it.
//   specs.override_with_pipeline_params (pipelines.py line 462) -> the caller applies it; run_pipeline reads the
//                                    stage fields as they are, as upstream does.
//
// SERVING mode (execution_mode == kServing) runs the same loop with the serving branches of upstream:
//   * source poll: after the autoscaler measurements, before the tasks are added (lines 697-709). A non-blocking get
//     from the source; an empty source is skipped; a None item (kStop) is the termination signal and ends the loop at
//     once (lines 703-705). An item goes to the input queue (line 709).
//   * sink: the last stage's completed tasks go to the sink, in the order they were popped, instead of the output
//     queue (lines 723-727). When serving queues are given, the sink takes them in any mode, as upstream does (line
//     723 tests serving_queues, not the mode).
//   * no stage is ever marked done in SERVING, so the loop never ends because the input ran out (lines 799-801).
//   * serving_queues None in SERVING mode is an error (the upstream assert, line 699). It is raised as
//     std::invalid_argument, because the caller supplies the queues.
// The upstream queues are in-process multiprocessing queues. The C++ runtime has none, so the Ray driver supplies
// its own source and sink (a directory queue; see the README, "serving").
//
// Not ported:
//   * PipelineMonitor (lines 649-655, 686-689), _StreamingLoopMetrics (lines 640, 691-692), the executor timing
//     (lines 659-693 and 795, 822-823) and all logging. None of it changes what the loop does.
//   * The "initial length" passed to PipelineMonitor (line 608): it is only used by the monitor.
//   * ray.get on the serving sink: the sink receives the reference (see ServingSink).
//
// Deviations and details:
//   * ActorPool.stop() (actor_pool.py 1496-1526) is not a method of the port. LoopPool::stop deletes every worker
//     group through ActorPool::delete_worker_group (kills the actors, and reports the removal to the allocator).
//     The queue clearing of stop() has nothing to drop at the only call site: a stage is stopped only when
//     has_work_or_completed() is false (line 806), so its task queue, completed tasks and used slots are empty. The
//     queued creations and deletions and the node-setup set, which stop() also clears, are never read again: the
//     loop does not update a stopped stage.
//   * The allocator is kept in step with the pools through ActorPool::set_worker_group_observer: a group the pool
//     adds is added to the allocator with the WorkerGroup the autoscaler produced (LoopPool keeps it by id), and a
//     group the pool deletes is removed from it. This covers the restart of a long-running actor (remove and add of
//     the same group), where upstream calls remove_worker and then add_worker inside the pool.
//   * The "No progress made" branch of Queue.maybe_get_batch is unreachable with one thread (see streaming_queue.h).
//   * The first-stage branch of upstream lines 777-778 (`elif maybe_task is None: break`) follows an `if` on the same
//     test, so it cannot run; it is not ported.
//
// Errors: a SERVING pipeline without serving_queues throws std::invalid_argument when the loop reaches the source
// poll (upstream AssertionError, line 699; the C++ caller supplies the queues, so it is an argument error). Insufficient
// CPU or GPU (upstream ValueError) throws
// std::invalid_argument. A missing mode_specific or slots_per_actor (upstream assert) throws std::logic_error.
// A zero autoscale_interval_s (upstream ZeroDivisionError) throws std::domain_error. Errors from the pools, the
// autoscaler and the allocator propagate unchanged.

#include <cstddef>
#include <cstdint>
#include <functional>
#include <vector>

#include "curator/third_party/cosmos_xenna/pipelines/private/streaming_autoscaler.h"
#include "curator/third_party/cosmos_xenna/pipelines/private/streaming_queue.h"
#include "curator/third_party/cosmos_xenna/ray_utils/actor_pool.h"
#include "curator/third_party/cosmos_xenna/scheduling/allocator.h"
#include "curator/third_party/cosmos_xenna/scheduling/resources.h"

namespace curator {
namespace cosmos_xenna {
namespace pipelines {
namespace streaming {

// time.sleep(seconds).
using Sleeper = std::function<void(double seconds)>;

// The monotonic clock, in seconds (the default Clock of the loop).
double monotonic_clock_seconds();

// timing.RateLimitChecker(freq_hz). can_call() is true when the clock has reached the next due time (it starts at 0);
// a call that returns true (and is not check_only) moves the due time to now + 1 / freq_hz.
class RateLimitChecker {
public:
    // A zero frequency throws std::domain_error from can_call() when it would divide by it (upstream:
    // ZeroDivisionError at the same point).
    explicit RateLimitChecker(double freq_hz, Clock clock = Clock());

    bool can_call(bool check_only = false);

private:
    double freq_hz_;
    double next_time_;
    Clock clock_;
};

// timing.RateLimiter(freq_hz).sleep(). The first call only records the time. A later call sleeps for the rest of
// the period 1 / freq_hz, measured from the last recorded time, and records the time again. Upstream tests the
// recorded time for truth, so a recorded time of exactly 0 counts as "not recorded"; this is kept. A zero frequency
// throws std::domain_error from sleep() on a call that divides by it.
class RateLimiter {
public:
    RateLimiter(double freq_hz, Clock clock = Clock(), Sleeper sleeper = Sleeper());

    void sleep();

private:
    double freq_;
    double last_time_;
    Clock clock_;
    Sleeper sleeper_;
};

// The result of source.get(block=False) (streaming.py lines 701-709). kEmpty is queue.Empty (line 706), kItem a task,
// and kStop a None task, the termination signal (lines 703-705).
enum class ServingGet { kEmpty, kItem, kStop };

// The source half of upstream's ServingQueues (specs.py line 463-466). The loop polls it once per round in SERVING
// mode. On kItem, *item is the object the loop appends to the input queue, as upstream appends the task.
class ServingSource {
public:
    virtual ~ServingSource() {}
    virtual ServingGet try_get(ObjectHandle* item) = 0;
};

// The sink half of ServingQueues (specs.py line 467-468). The loop hands it the reference of one result, where
// upstream calls sink.put(ray.get(data_ref), block=True, timeout=None) (line 727). The fetch (ray.get) is the sink's:
// its put receives the reference and writes the value it stands for. put blocks until the value is accepted.
class ServingSink {
public:
    virtual ~ServingSink() {}
    virtual void put(ObjectHandle data_ref) = 0;
};

// ServingQueues (specs.py 463-469): both queues, or none. The pointers are not owned; they must outlive the call.
struct ServingQueues {
    ServingSource* source = nullptr;
    ServingSink* sink = nullptr;
};

// The pipeline as run_pipeline reads it: the config with mode_specific, and the stages in order, and the initial
// input (pipeline_spec.input_data, placed under the node None, line 606). serving_queues is PipelineSpec's (line 490):
// null when upstream has None there.
struct LoopPipelineSpec {
    AutoscalerPipelineSpec pipeline;
    std::vector<ObjectHandle> input_data;
    const ServingQueues* serving_queues = nullptr;
};

// The state the round hook can read. The references are valid during the call only.
struct RoundView {
    // Rounds finished before this one: 0 at the first call of the hook.
    long long round;
    const std::vector<bool>& stage_is_dones;
    const Queue& input_queue;
    const std::vector<Queue>& queues;
    const std::vector<const ray_utils::ActorPool*>& pools;
    const scheduling::WorkerAllocator& allocator;
    // True while an autoscale calculation has been started and not yet applied (upstream: _autoscale_future is set).
    bool autoscale_pending;
};

// Called where upstream calls rate_limiter.sleep() (line 821): once per round, after the stage finish check, and
// not on the round that ends the loop (upstream breaks before the sleep).
using RoundEndHook = std::function<void(const RoundView&)>;

// The Ray-facing hooks and the clock of one run. Empty functions take the defaults noted in the header comment.
struct LoopHooks {
    Clock clock;
    Sleeper sleep;
    Executor executor;
    std::function<ObjectHandle(ObjectHandle)> put;
    RoundEndHook on_round_end;
};

// What run_pipeline returns: the refs upstream passes to ray.get (queues[-1].get_all_samples()) when
// return_last_stage_outputs is set, in the order get_all_samples returns them. has_outputs is false otherwise
// (upstream returns None).
struct PipelineResult {
    bool has_outputs = false;
    std::vector<ObjectHandle> outputs;
};

// _verify_enough_resources (streaming.py lines 385-419). Throws std::invalid_argument for a CPU or GPU shortage.
void verify_enough_resources(const AutoscalerPipelineSpec& pipeline_spec,
                             const scheduling::ClusterResources& cluster_resources);

// run_pipeline (streaming.py lines 589-832), the STREAMING loop, and the SERVING loop when the config is kServing
// (see the header comment). The allocator is the one the pools and the autoscaler share; it is updated as the pools add and
// delete worker groups. The runtime serves every pool's actors, and rng is the module-level RNG of upstream (the
// queues shuffle with it, in order).
PipelineResult run_pipeline(const LoopPipelineSpec& spec, const scheduling::ClusterResources& cluster_resources,
                            scheduling::WorkerAllocator& allocator, ray_utils::ActorRuntime& runtime, PyRandom& rng,
                            const LoopHooks& hooks = LoopHooks());

}  // namespace streaming
}  // namespace pipelines
}  // namespace cosmos_xenna
}  // namespace curator

#endif  // CURATOR_THIRD_PARTY_COSMOS_XENNA_PIPELINES_PRIVATE_STREAMING_LOOP_H
