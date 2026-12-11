#include "curator/third_party/cosmos_xenna/pipelines/private/batch.h"

#include <cmath>
#include <cstddef>
#include <memory>
#include <stdexcept>
#include <utility>
#include <vector>

#include "curator/third_party/cosmos_xenna/pipelines/private/loop_pool.h"
#include "curator/third_party/cosmos_xenna/pipelines/private/specs.h"
#include "curator/third_party/cosmos_xenna/scheduling/autoscaling_algorithms.h"

namespace curator {
namespace cosmos_xenna {
namespace pipelines {
namespace batch {

namespace {

// _MAX_MAIN_LOOP_RATE_HZ (batch.py line 40).
constexpr double kMaxMainLoopRateHz = 100.0;

// grouping.split_by_chunk_size (cosmos_xenna/utils/grouping.py, default drop_incomplete_chunk=False): chunks of
// chunk_size items, the last one possibly short. The upstream loop closes a chunk as soon as it holds chunk_size
// items, so a chunk size below 1 gives single-item chunks.
template <typename T>
std::vector<std::vector<T>> split_by_chunk_size(const std::vector<T>& items, std::size_t chunk_size) {
    std::vector<std::vector<T>> groups;
    std::vector<T> current;
    for (const T& item : items) {
        current.push_back(item);
        if (current.size() >= chunk_size) {
            groups.push_back(current);
            current.clear();
        }
    }
    if (!current.empty()) {
        groups.push_back(current);
    }
    return groups;
}

// batch.py: inputs = [actor_pool.Task(group, None) for group in groups] (lines 139-140 and 100-104). With put, every
// element goes through the ray.put hook first, in order, as the list comprehension of line 103 does.
std::vector<streaming::Task> make_tasks(const std::vector<std::vector<streaming::ObjectHandle>>& groups,
                                        const std::function<streaming::ObjectHandle(streaming::ObjectHandle)>& put) {
    std::vector<streaming::Task> tasks;
    tasks.reserve(groups.size());
    for (const std::vector<streaming::ObjectHandle>& group : groups) {
        streaming::Task task;
        task.origin_node_id = streaming::NodeId::none();
        for (streaming::ObjectHandle value : group) {
            task.task_data.push_back(put ? put(value) : value);
        }
        tasks.push_back(task);
    }
    return tasks;
}

// batch.py lines 43-84: _determine_number_of_workers_and_scale_pool. The re-used streaming autoscaling algorithm
// (run_fragmentation_autoscaler) is run once for the one stage, and the workers it adds are added to the pool.
void determine_number_of_workers_and_scale_pool(const streaming::PipelineStageSpec& stage_spec,
                                                streaming::ActorPoolInterface& pool,
                                                const scheduling::WorkerShape& worker_shape,
                                                const scheduling::ClusterResources& cluster_resources,
                                                scheduling::WorkerIdFactory& worker_id_factory) {
    // Lines 54-56: num_workers, or ceil(num_nodes * num_workers_per_node) when that is set (it overrides num_workers).
    bool has_requested = false;
    long long requested = 0;
    if (stage_spec.spec.has_num_workers) {
        has_requested = true;
        requested = stage_spec.spec.num_workers;
    }
    if (stage_spec.spec.has_num_workers_per_node) {
        has_requested = true;
        const double ceiled = std::ceil(static_cast<double>(cluster_resources.num_nodes()) *
                                        stage_spec.spec.num_workers_per_node);
        if (!(ceiled >= 0.0)) {
            throw std::invalid_argument("can't convert negative int to unsigned");  // Rust usize (pyo3 OverflowError)
        }
        requested = static_cast<long long>(ceiled);
    }
    if (has_requested && requested < 0) {
        throw std::invalid_argument("can't convert negative int to unsigned");  // Rust usize (pyo3 OverflowError)
    }

    // Lines 58-72: the problem has one stage, named after the pool, with stage_batch_size=1 and over_provision_factor
    // None; the state has no workers and two slots per worker, and the estimate is one batch per second per worker
    // with one return per batch.
    scheduling::ProblemStage problem_stage(pool.name(), 1, worker_shape);
    problem_stage.has_requested_num_workers = has_requested;
    problem_stage.requested_num_workers = static_cast<std::size_t>(requested);
    const scheduling::Problem problem(cluster_resources, std::vector<scheduling::ProblemStage>(1, problem_stage));
    const scheduling::ProblemState state(std::vector<scheduling::ProblemStageState>(
        1, scheduling::ProblemStageState(pool.name(), std::vector<scheduling::ProblemWorkerGroupState>(), 2, false)));
    scheduling::Estimates estimates;
    estimates.stages.push_back(scheduling::Estimate(scheduling::OptionalDouble::some(1.0),
                                                    scheduling::OptionalDouble::some(1.0)));

    // Lines 73-80: the call with overallocation_target=1.0 and the shared worker id factory.
    const scheduling::Solution solution =
        scheduling::run_fragmentation_autoscaler(problem, state, estimates, 1.0, worker_id_factory);
    if (solution.stages.empty()) {
        throw std::out_of_range("list index out of range (solution.stages[0], batch.py line 82)");
    }
    // Line 82.
    if (!solution.stages[0].deleted_workers.empty()) {
        throw std::logic_error("assertion failed: solution.stages[0].deleted_workers == [] (batch.py line 82)");
    }
    // Lines 83-84.
    for (const scheduling::ProblemWorkerGroupState& worker_to_add : solution.stages[0].new_workers) {
        pool.add_actor_to_create(worker_to_add.to_worker_group(pool.name()));
    }
}

}  // namespace

streaming::PipelineResult run_pipeline(const BatchPipelineSpec& spec,
                                       const scheduling::ClusterResources& cluster_resources,
                                       scheduling::WorkerAllocator& allocator, ray_utils::ActorRuntime& runtime,
                                       const BatchHooks& hooks) {
    const streaming::AutoscalerPipelineSpec& pipeline_spec = spec.pipeline;
    const private_::PipelineConfig& config = pipeline_spec.config;
    // Line 99: pipeline_spec.stages[0] is the first stage (an IndexError upstream when there are none).
    if (pipeline_spec.stages.empty()) {
        throw std::out_of_range("list index out of range (pipeline_spec.stages[0], batch.py line 99)");
    }
    const streaming::Clock clock = hooks.clock ? hooks.clock : streaming::Clock(streaming::monotonic_clock_seconds);

    // Line 97: the worker id factory is shared by every stage of the run.
    scheduling::WorkerIdFactory worker_id_factory;

    // Lines 99-104: the inputs are split by the first stage's stage_batch_size, and every element is put.
    std::vector<streaming::Task> inputs =
        make_tasks(split_by_chunk_size(spec.input_data, pipeline_spec.stages[0].stage_batch_size), hooks.put);
    std::vector<streaming::ObjectHandle> outputs;
    streaming::RateLimiter rate_limiter(kMaxMainLoopRateHz, clock, hooks.sleep);

    // Lines 111-127: one pool per stage, in order. The stage's shape is the one make_actor_pool_stage_from_stage_spec
    // computes (specs.py 556-559), and the pool's settings are the stage's and the config's.
    std::vector<std::unique_ptr<ray_utils::ActorPool>> pools;
    std::vector<std::unique_ptr<streaming::LoopPool>> loop_pools;
    std::vector<const ray_utils::ActorPool*> pool_views;
    std::vector<scheduling::WorkerShape> worker_shapes;
    // One cluster port registry for the run (batch.py line 95), shared by the pools.
    const std::shared_ptr<ray_utils::ClusterPortRegistry> port_registry =
        std::make_shared<ray_utils::ClusterPortRegistry>();
    for (std::size_t idx = 0; idx < pipeline_spec.stages.size(); ++idx) {
        const streaming::PipelineStageSpec& stage = pipeline_spec.stages[idx];
        if (!stage.spec.has_slots_per_actor) {
            throw std::logic_error(
                "slots_per_actor is None (upstream assert, specs.py make_actor_pool_stage_from_stage_spec)");
        }
        const private_::ActorPoolStageParams stage_params = private_::make_actor_pool_stage_params(
            config, stage.spec, static_cast<long long>(idx), static_cast<double>(stage.required_resources.gpus),
            static_cast<long long>(stage.stage_batch_size));
        worker_shapes.push_back(stage.required_resources.to_shape(cluster_resources));
        pools.emplace_back(new ray_utils::ActorPool(stage_params.name,
                                                    static_cast<std::size_t>(stage.spec.slots_per_actor),
                                                    stage.stage_batch_size,
                                                    streaming::stage_pool_params(config, stage), runtime, clock));
        pools.back()->set_cluster_port_registry(port_registry);
        loop_pools.emplace_back(new streaming::LoopPool(*pools.back(), allocator));
        pool_views.push_back(pools.back().get());
    }

    // Lines 135-162: the stages run one after another.
    const std::size_t num_stages = pipeline_spec.stages.size();
    long long round = 0;
    for (std::size_t idx = 0; idx < num_stages; ++idx) {
        const streaming::PipelineStageSpec& stage = pipeline_spec.stages[idx];
        ray_utils::ActorPool& pool = *pools[idx];
        streaming::LoopPool& loop_pool = *loop_pools[idx];
        if (idx != 0) {
            // Lines 138-141: the previous stage's outputs, regrouped by this stage's stage_batch_size.
            inputs = make_tasks(split_by_chunk_size(outputs, stage.stage_batch_size), nullptr);
            outputs.clear();
        }

        // Lines 143-144: every input is queued before the pool is scaled.
        for (const streaming::Task& input : inputs) {
            pool.add_task(input);
        }
        if (hooks.on_stage_start) {
            hooks.on_stage_start(idx, inputs);
        }

        // Line 146.
        determine_number_of_workers_and_scale_pool(stage, loop_pool, worker_shapes[idx], cluster_resources,
                                                   worker_id_factory);

        // Lines 147-160.
        while (pool.has_work_or_completed()) {
            loop_pool.update();
            // Line 154: the completed tasks, newest first (pop_all_deque_elements).
            const std::vector<streaming::Task> latest_outputs = streaming::pop_all_completed_tasks(pool);
            // Lines 157-159: record the outputs when this is not the last stage, or when the caller asked for them.
            const bool is_last_stage = idx + 1 == num_stages;
            if (!is_last_stage || config.return_last_stage_outputs) {
                for (const streaming::Task& out_task : latest_outputs) {
                    outputs.insert(outputs.end(), out_task.task_data.begin(), out_task.task_data.end());
                }
            }
            // Line 160.
            rate_limiter.sleep();
            if (hooks.on_round_end) {
                const RoundView view{round, idx, latest_outputs, outputs, pool_views, allocator};
                hooks.on_round_end(view);
            }
            ++round;
        }

        // Line 162. The stage's workers are released; the pool is not used again.
        loop_pool.stop();
        if (hooks.on_stage_end) {
            hooks.on_stage_end(idx, outputs);
        }
    }

    // Lines 163-166: the last stage's outputs, when asked for.
    streaming::PipelineResult result;
    if (config.return_last_stage_outputs) {
        result.has_outputs = true;
        result.outputs = outputs;
    }
    return result;
}

}  // namespace batch
}  // namespace pipelines
}  // namespace cosmos_xenna
}  // namespace curator
