// Port of the glue layer of upstream cosmos-xenna v0.2.0 streaming.py (see the header for the mapping and for
// what is not ported).

#include "curator/third_party/cosmos_xenna/pipelines/private/streaming_autoscaler.h"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <stdexcept>
#include <string>
#include <utility>

namespace curator {
namespace cosmos_xenna {
namespace pipelines {
namespace streaming {

namespace {

// Upstream: pipeline_spec.config.mode_specific.<field>. None raises AttributeError.
const private_::StreamingSpecificSpec& mode_specific_or_throw(const AutoscalerPipelineSpec& pipeline_spec) {
    if (!pipeline_spec.config.has_mode_specific) {
        throw std::logic_error("'NoneType' object has no attribute 'autoscale_speed_estimation_window_duration_s'");
    }
    return pipeline_spec.config.mode_specific;
}

// Python int -> usize (pyo3 raises OverflowError for a negative value).
std::size_t to_usize(long long value, const char* field) {
    if (value < 0) {
        throw std::invalid_argument(std::string(field) + " must be non-negative (cannot convert to usize)");
    }
    return static_cast<std::size_t>(value);
}

ActorPoolInterface* require_pool(ActorPoolInterface* pool) {
    if (pool == nullptr) {
        throw std::invalid_argument("null actor pool");
    }
    return pool;
}

// The default executor: runs the job now, on the calling thread.
Executor inline_executor() {
    return [](std::function<void()> job) { job(); };
}

}  // namespace

double wall_clock_seconds() {
    return std::chrono::duration<double>(std::chrono::system_clock::now().time_since_epoch()).count();
}

scheduling::Problem make_problem_from_pipeline_spec(const AutoscalerPipelineSpec& pipeline_spec,
                                                    const scheduling::ClusterResources& cluster_resources) {
    std::vector<scheduling::ProblemStage> out_stages;
    const std::size_t num_nodes = cluster_resources.num_nodes();
    for (std::size_t idx = 0; idx < pipeline_spec.stages.size(); ++idx) {
        const PipelineStageSpec& stage = pipeline_spec.stages[idx];

        bool has_num_workers = false;
        std::size_t num_workers = 0;
        if (stage.spec.has_num_workers) {
            has_num_workers = true;
            num_workers = to_usize(stage.spec.num_workers, "num_workers");
        } else if (stage.spec.has_num_workers_per_node) {
            // math.ceil(stage.num_workers_per_node * num_nodes) is a float product, then a ceil.
            const double ceiled =
                std::ceil(stage.spec.num_workers_per_node * static_cast<double>(num_nodes));
            if (!(ceiled >= 0.0)) {
                throw std::invalid_argument("num_workers_per_node must give a non-negative worker count");
            }
            has_num_workers = true;
            num_workers = static_cast<std::size_t>(ceiled);
        }

        scheduling::ProblemStage out(private_::stage_spec_name(stage.spec, true, static_cast<long long>(idx)),
                                     stage.stage_batch_size,
                                     stage.required_resources.to_shape(cluster_resources));
        if (has_num_workers) {
            out.has_requested_num_workers = true;
            out.requested_num_workers = num_workers;
        }
        if (stage.spec.has_over_provision_factor) {
            // Upstream passes a Python float to an Option<f32>, which rounds to nearest.
            out.has_over_provision_factor = true;
            out.over_provision_factor = static_cast<float>(stage.spec.over_provision_factor);
        }
        out_stages.push_back(out);
    }
    return scheduling::Problem(cluster_resources, std::move(out_stages));
}

scheduling::TaskMeasurement make_task_measurement_from_task_metadata(const TaskResultMetadata& metadata) {
    return scheduling::TaskMeasurement(metadata.timing.process_start_time_s, metadata.timing.process_end_time_s,
                                       metadata.num_returns);
}

scheduling::ProblemWorkerGroupState make_problem_worker_state_from_worker_state(const scheduling::WorkerGroup& state) {
    return scheduling::ProblemWorkerGroupState::make_from_worker_group_state(state);
}

Autoscaler::Autoscaler(scheduling::WorkerAllocator& worker_allocator, const AutoscalerPipelineSpec& pipeline_spec,
                       const scheduling::ClusterResources& cluster_resources, Clock clock, Executor executor)
    : allocator_(worker_allocator),
      algorithm_(std::make_shared<scheduling::FragmentationBasedAutoscaler>(
          mode_specific_or_throw(pipeline_spec).autoscale_speed_estimation_window_duration_s,
          to_usize(mode_specific_or_throw(pipeline_spec).autoscale_speed_estimation_min_data_points,
                   "autoscale_speed_estimation_min_data_points"))),
      executor_(executor ? std::move(executor) : inline_executor()),
      clock_(clock ? std::move(clock) : Clock(wall_clock_seconds)),
      pending_() {
    algorithm_->setup(make_problem_from_pipeline_spec(pipeline_spec, cluster_resources));
}

void Autoscaler::add_measurements(const std::vector<std::vector<TaskResultMetadata>>& task_metadata_per_pool) {
    std::vector<scheduling::StageMeasurements> stage_measurements;
    stage_measurements.reserve(task_metadata_per_pool.size());
    for (const std::vector<TaskResultMetadata>& metadatas : task_metadata_per_pool) {
        std::vector<scheduling::TaskMeasurement> tasks;
        tasks.reserve(metadatas.size());
        for (const TaskResultMetadata& metadata : metadatas) {
            tasks.push_back(make_task_measurement_from_task_metadata(metadata));
        }
        stage_measurements.emplace_back(std::move(tasks));
    }
    // Upstream calls time.time() for Measurements.time first, then for the update: keep that order.
    const double measured_at = clock_();
    scheduling::Measurements measurements(measured_at, std::move(stage_measurements));
    const double now = clock_();
    algorithm_->update_with_measurements(now, measurements);
}

scheduling::ProblemState Autoscaler::make_problem_state(const std::vector<ActorPoolInterface*>& pools,
                                                        const std::vector<bool>& stages_is_dones) const {
    std::vector<scheduling::ProblemStageState> stages;
    const std::size_t count = std::min(pools.size(), stages_is_dones.size());
    stages.reserve(count);
    for (std::size_t i = 0; i < count; ++i) {
        ActorPoolInterface* pool = require_pool(pools[i]);
        const std::vector<scheduling::WorkerGroup> workers = allocator_.get_workers_in_stage(pool->name());
        std::vector<scheduling::ProblemWorkerGroupState> groups;
        groups.reserve(workers.size());
        for (const scheduling::WorkerGroup& worker : workers) {
            groups.push_back(make_problem_worker_state_from_worker_state(worker));
        }
        stages.emplace_back(pool->name(), std::move(groups), pool->slots_per_actor(), stages_is_dones[i]);
    }
    return scheduling::ProblemState(std::move(stages));
}

void Autoscaler::start_autoscale_calculation(const std::vector<ActorPoolInterface*>& pools,
                                             const std::vector<bool>& stages_is_dones) {
    // Upstream logs and returns while a future is pending (not yet applied), whether or not it has finished.
    if (pending_) {
        return;
    }
    scheduling::ProblemState problem_state = make_problem_state(pools, stages_is_dones);
    // Upstream passes time.time() to autoscale() when it submits the call.
    const double now = clock_();

    auto pending = std::make_shared<PendingCalculation>();
    pending_ = pending;
    std::shared_ptr<scheduling::FragmentationBasedAutoscaler> algorithm = algorithm_;
    try {
        executor_([algorithm, pending, now, problem_state]() {
            try {
                pending->result = algorithm->autoscale(now, problem_state);
            } catch (...) {
                pending->error = std::current_exception();
            }
            pending->done = true;
        });
    } catch (...) {
        // submit() failed: upstream never assigns the future, so nothing is pending.
        pending_.reset();
        throw;
    }
}

bool Autoscaler::apply_autoscale_result_if_ready(const std::vector<ActorPoolInterface*>& pools,
                                                 scheduling::Solution* applied) {
    if (!pending_ || !pending_->done) {
        return false;
    }
    // future.result() re-raises. The calculation stays pending, as upstream keeps _autoscale_future set.
    if (pending_->error) {
        std::rethrow_exception(pending_->error);
    }

    const scheduling::Solution& result = pending_->result;
    const std::size_t count = std::min(result.stages.size(), pools.size());
    for (std::size_t i = 0; i < count; ++i) {
        ActorPoolInterface* pool = require_pool(pools[i]);
        const scheduling::StageSolution& stage = result.stages[i];
        pool->set_num_slots_per_actor(stage.slots_per_worker);
        for (const scheduling::ProblemWorkerGroupState& worker : stage.new_workers) {
            pool->add_actor_to_create(worker.to_worker_group(pool->name()));
        }
        for (const scheduling::ProblemWorkerGroupState& worker : stage.deleted_workers) {
            pool->add_actor_to_delete(worker.to_worker_group(pool->name()));
        }
    }
    if (applied != nullptr) {
        *applied = result;
    }
    pending_.reset();
    return true;
}

}  // namespace streaming
}  // namespace pipelines
}  // namespace cosmos_xenna
}  // namespace curator
