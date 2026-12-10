#ifndef CURATOR_THIRD_PARTY_COSMOS_XENNA_PIPELINES_PRIVATE_BATCH_H
#define CURATOR_THIRD_PARTY_COSMOS_XENNA_PIPELINES_PRIVATE_BATCH_H

// Port of the BATCH mode of upstream cosmos-xenna v0.2.0 cosmos_xenna/pipelines/private/batch.py:
//   _determine_number_of_workers_and_scale_pool (lines 43-84) and run_pipeline (lines 87-166).
// The replay is tests/cosmos_xenna_batch_test.cc, which runs tests/fixtures/cosmos_batch_fixture.txt stage by stage
// and round by round. The fixture comes from tools/fixtures/cosmos_batch/gen_fixture.py, which runs the upstream
// run_pipeline with a fake Ray side and a simulated clock.
//
// BATCH runs the stages one after another. Each stage's pool is filled with all of its input before the pool is
// scaled, and it runs until it has no work and no completed task; then the pool is stopped and the next stage starts.
// There is no periodic autoscaling, no input queue back-pressure and no stage-to-stage overlap (the STREAMING loop,
// streaming_loop.h, does all three). Work stealing is the pool's own setting, as in upstream.
//
// Loop body, in upstream order (batch.py line numbers in brackets):
//   the inputs are split by the first stage's stage_batch_size, and each element is ray.put [99-104];
//   the pools are built, with the work-stealing settings [108-127]; then for each stage [135]: the inputs of every
//   stage after the first are the previous stage's outputs, split by this stage's stage_batch_size [138-141]; every
//   input is added to the pool [143-144]; the pool is scaled to the requested workers [146] (the StageSpec's
//   num_workers, or ceil(num_workers_per_node * nodes)); then while the pool has work or completed tasks [147]:
//   update [148], take the completed tasks [154], record the outputs when this is not the last stage or
//   return_last_stage_outputs is set [157-159], rate_limiter.sleep() [160]; then pool.stop() [162]. At the end, the
//   last stage's outputs are returned when return_last_stage_outputs is set [163-164].
//
// Python -> C++ mapping:
//   ray.put(x)                     -> BatchHooks::put (ObjectHandle -> ObjectHandle). Identity when not set.
//   ray.get(outputs)               -> the result holds the ObjectHandles upstream passes to ray.get; the caller resolves
//                                     them (streaming::PipelineResult, as the STREAMING loop does).
//   WorkerAllocator.make(...)      -> the caller passes the allocator, as for the STREAMING loop.
//   WorkerIdFactory()              -> created by run_pipeline, shared by the stages (one factory for the run).
//   time.time() / time.sleep(s)    -> BatchHooks::clock / BatchHooks::sleep (defaults: monotonic clock, real sleep).
//   timing.RateLimiter(100)        -> streaming::RateLimiter on the same clock and sleeper.
//   ThreadPoolExecutor             -> not used: BATCH never runs an autoscale calculation in a thread.
//   specs.make_actor_pool_stage_from_stage_spec (specs.py 538-) -> private_::make_actor_pool_stage_params.
//   PipelineSpec.stages[0] (line 99) -> the upstream IndexError (std::out_of_range) when the pipeline has no stages.
//
// Not ported:
//   * PipelineMonitor (lines 129-134, and its update at 151-153) and all logging. The monitor update only logs.
//   * The execution mode check. Upstream's pipelines.py dispatches BATCH here; run_pipeline itself does not check it, and
//     neither does this port.
//   * SERVING mode. pipelines.py never sends it here; there is no port of it.
//   * The ActorPool.stop() queue clearing that is not observable at the call site (see streaming_loop.h, LoopPool).
//
// Deviations:
//   * Scaling happens once per stage, at the start of the stage (there is no periodic rescaling, as upstream). A
//     requested count the allocator cannot place is the allocator's answer, as upstream.
//   * No resource check across the stages: upstream's _verify_enough_resources is a STREAMING check, and the stages of a
//     BATCH run do not overlap, so a pipeline whose stages sum to more CPUs than the cluster runs (one stage at a time).

#include <cstddef>
#include <functional>
#include <vector>

#include "curator/third_party/cosmos_xenna/pipelines/private/streaming_autoscaler.h"
#include "curator/third_party/cosmos_xenna/pipelines/private/streaming_loop.h"
#include "curator/third_party/cosmos_xenna/pipelines/private/streaming_queue.h"
#include "curator/third_party/cosmos_xenna/ray_utils/actor_pool.h"
#include "curator/third_party/cosmos_xenna/scheduling/allocator.h"
#include "curator/third_party/cosmos_xenna/scheduling/resources.h"

namespace curator {
namespace cosmos_xenna {
namespace pipelines {
namespace batch {

// The pipeline as run_pipeline reads it: the config and the stages (the autoscaler fields of the config and the
// mode_specific block are not read), and the initial input (pipeline_spec.input_data).
struct BatchPipelineSpec {
    streaming::AutoscalerPipelineSpec pipeline;
    std::vector<streaming::ObjectHandle> input_data;
};

// The state at the end of one round of a stage (where upstream calls rate_limiter.sleep(), line 160), after the round's
// completed tasks have been taken and recorded.
struct RoundView {
    // Rounds finished before this one, counted across all stages.
    long long round;
    // The stage the round belongs to.
    std::size_t stage;
    // The tasks popped this round, newest first (upstream: latest_outputs).
    const std::vector<streaming::Task>& completed;
    // The outputs of the stage so far (upstream: outputs), including this round's.
    const std::vector<streaming::ObjectHandle>& outputs;
    // Every stage's pool, in stage order.
    const std::vector<const ray_utils::ActorPool*>& pools;
    // The allocator the pools share.
    const scheduling::WorkerAllocator& allocator;
};

// The Ray-facing hooks and the clock of one run. Empty functions take the defaults noted above.
struct BatchHooks {
    streaming::Clock clock;
    streaming::Sleeper sleep;
    std::function<streaming::ObjectHandle(streaming::ObjectHandle)> put;
    // Called once per stage, after its inputs are added to the pool and before the pool is scaled (lines 143-146).
    std::function<void(std::size_t stage, const std::vector<streaming::Task>& inputs)> on_stage_start;
    // Called once per round, where upstream calls rate_limiter.sleep() (line 160).
    std::function<void(const RoundView&)> on_round_end;
    // Called once per stage, after the pool is stopped (line 162), with the stage's recorded outputs.
    std::function<void(std::size_t stage, const std::vector<streaming::ObjectHandle>& outputs)> on_stage_end;
};

// run_pipeline (batch.py lines 87-166). The allocator is the one the pools share; it is updated as the pools add and
// delete worker groups. When return_last_stage_outputs is set, the result holds the last stage's outputs in the order
// upstream returns them (ray.get of the list), and has_outputs is true; otherwise has_outputs is false (upstream: None).
streaming::PipelineResult run_pipeline(const BatchPipelineSpec& spec,
                                       const scheduling::ClusterResources& cluster_resources,
                                       scheduling::WorkerAllocator& allocator, ray_utils::ActorRuntime& runtime,
                                       const BatchHooks& hooks = BatchHooks());

}  // namespace batch
}  // namespace pipelines
}  // namespace cosmos_xenna
}  // namespace curator

#endif  // CURATOR_THIRD_PARTY_COSMOS_XENNA_PIPELINES_PRIVATE_BATCH_H
