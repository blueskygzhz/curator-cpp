#include "curator/third_party/cosmos_xenna/pipelines/private/streaming_loop.h"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <deque>
#include <map>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "curator/third_party/cosmos_xenna/pipelines/private/loop_pool.h"
#include "curator/third_party/cosmos_xenna/pipelines/private/specs.h"
#include "curator/third_party/cosmos_xenna/utils/approx.h"

namespace curator {
namespace cosmos_xenna {
namespace pipelines {
namespace streaming {

namespace {

// _MAX_MAIN_LOOP_RATE_HZ (streaming.py line 48).
constexpr double kMaxMainLoopRateHz = 100.0;

std::string format_double(double value) {
    char buf[64];
    std::snprintf(buf, sizeof buf, "%g", value);
    return buf;
}

// The task metadata of a pool (task_extra_data), in pop_all_deque_elements order, then cleared (line 684).
std::vector<TaskResultMetadata> pop_all_task_metadata(ray_utils::ActorPool& pool) {
    std::vector<TaskResultMetadata> out;
    const std::deque<ray_utils::TaskResultMetadata>& metadatas = pool.task_result_metadatas();
    out.reserve(metadatas.size());
    for (std::deque<ray_utils::TaskResultMetadata>::const_reverse_iterator it = metadatas.rbegin();
         it != metadatas.rend(); ++it) {
        TaskResultMetadata converted;
        converted.timing.process_start_time_s = it->timing.process_start_time_s;
        converted.timing.process_end_time_s = it->timing.process_end_time_s;
        converted.num_returns = static_cast<std::uint32_t>(it->num_returns);
        out.push_back(converted);
    }
    pool.clear_task_result_metadatas();
    return out;
}

bool all_true(const std::vector<bool>& flags) {
    return std::all_of(flags.begin(), flags.end(), [](bool flag) { return flag; });
}

}  // namespace

double monotonic_clock_seconds() {
    return std::chrono::duration<double>(std::chrono::steady_clock::now().time_since_epoch()).count();
}

RateLimitChecker::RateLimitChecker(double freq_hz, Clock clock)
    : freq_hz_(freq_hz), next_time_(0.0), clock_(clock ? std::move(clock) : Clock(monotonic_clock_seconds)) {}

bool RateLimitChecker::can_call(bool check_only) {
    // timing.RateLimitChecker.can_call (timing.py lines 137-155)
    const double current_time = clock_();
    if (current_time >= next_time_) {
        if (!check_only) {
            if (freq_hz_ == 0.0) {
                throw std::domain_error("float division by zero (RateLimitChecker frequency)");
            }
            next_time_ = current_time + 1.0 / freq_hz_;
        }
        return true;
    }
    return false;
}

RateLimiter::RateLimiter(double freq_hz, Clock clock, Sleeper sleeper)
    : freq_(freq_hz),
      last_time_(0.0),
      clock_(clock ? std::move(clock) : Clock(monotonic_clock_seconds)),
      sleeper_(sleeper ? std::move(sleeper) : Sleeper([](double seconds) {
          std::this_thread::sleep_for(std::chrono::duration<double>(seconds));
      })) {}

void RateLimiter::sleep() {
    // timing.RateLimiter.sleep (timing.py lines 47-63). `if not self._last_time`: a recorded time of 0 is "unset".
    if (last_time_ == 0.0) {
        last_time_ = clock_();
        return;
    }
    // time_to_sleep = self._last_time + 1.0 / self._freq - time.time()
    if (freq_ == 0.0) {
        throw std::domain_error("float division by zero (RateLimiter frequency)");
    }
    const double time_to_sleep = last_time_ + 1.0 / freq_ - clock_();
    if (time_to_sleep > 0) {
        sleeper_(time_to_sleep);
    }
    last_time_ = clock_();
}

void verify_enough_resources(const AutoscalerPipelineSpec& pipeline_spec,
                             const scheduling::ClusterResources& cluster_resources) {
    // streaming.py lines 385-419. The totals are read as doubles, and the requirements are summed in double, as
    // Python does with floats; the Rust-backed values (f32) enter the sums already rounded to f32.
    const scheduling::PoolOfResources totals = cluster_resources.total_pool();
    const std::size_t num_nodes = cluster_resources.nodes.size();

    double required_cpus = 0.0;
    double required_gpus = 0.0;
    for (const PipelineStageSpec& stage : pipeline_spec.stages) {
        long long num_required = 1;
        if (stage.spec.has_num_workers) {
            num_required = stage.spec.num_workers;
        } else if (stage.spec.has_num_workers_per_node) {
            num_required = static_cast<long long>(
                std::ceil(stage.spec.num_workers_per_node * static_cast<double>(num_nodes)));
        }
        const double per_worker_cpus = static_cast<double>(stage.required_resources.cpus);
        const double per_worker_gpus = static_cast<double>(stage.required_resources.gpus);
        required_cpus = required_cpus + per_worker_cpus * static_cast<double>(num_required);
        required_gpus = required_gpus + per_worker_gpus * static_cast<double>(num_required);
    }

    const double total_cpus = static_cast<double>(totals.cpus);
    const double total_gpus = static_cast<double>(totals.gpus);
    const std::string summary = "Cluster resources: cpus=" + format_double(total_cpus) +
                                " gpus=" + format_double(total_gpus) + "; required: cpus=" +
                                format_double(required_cpus) + " gpus=" + format_double(required_gpus);
    if (utils::float_lt(total_cpus, required_cpus)) {
        throw std::invalid_argument("Not enough CPU resources to run pipeline in streaming mode. Pipeline requires " +
                                    format_double(required_cpus) + " but only " + format_double(total_cpus) +
                                    " are available.\n" + summary);
    }
    if (utils::float_lt(total_gpus, required_gpus)) {
        throw std::invalid_argument("Not enough GPU resources to run pipeline in streaming mode. Pipeline requires " +
                                    format_double(required_gpus) + " but only " + format_double(total_gpus) +
                                    " are available.\n" + summary);
    }
}

PipelineResult run_pipeline(const LoopPipelineSpec& spec, const scheduling::ClusterResources& cluster_resources,
                            scheduling::WorkerAllocator& allocator, ray_utils::ActorRuntime& runtime, PyRandom& rng,
                            const LoopHooks& hooks) {
    const AutoscalerPipelineSpec& pipeline_spec = spec.pipeline;
    const private_::PipelineConfig& config = pipeline_spec.config;
    const ServingQueues* serving_queues = spec.serving_queues;
    if (serving_queues != nullptr && (serving_queues->source == nullptr || serving_queues->sink == nullptr)) {
        // ServingQueues is a pair: upstream builds both queues together (specs.py 463-469).
        throw std::invalid_argument("serving_queues needs both a source and a sink");
    }
    const bool serving = config.execution_mode == private_::ExecutionMode::kServing;
    verify_enough_resources(pipeline_spec, cluster_resources);  // line 597
    if (!config.has_mode_specific) {
        throw std::logic_error("mode_specific is None (upstream assert, line 598)");  // line 598
    }
    const private_::StreamingSpecificSpec& mode = config.mode_specific;
    const Clock clock = hooks.clock ? hooks.clock : Clock(monotonic_clock_seconds);

    // Queues (lines 605-610). input_queue.by_node_id[None].extend(input_data); the stage queues are empty.
    Queue input_queue;
    input_queue.extend(NodeId::none(), spec.input_data);
    const std::size_t num_stages = pipeline_spec.stages.size();
    std::vector<Queue> queues(num_stages);

    // Pools (lines 611-630): one per stage, in order.
    std::vector<std::unique_ptr<ray_utils::ActorPool>> pools;
    std::vector<std::unique_ptr<LoopPool>> loop_pools;
    std::vector<const ray_utils::ActorPool*> pool_views;
    // One cluster port registry for the run, shared by the pools (streaming.py line 603): rendezvous ports of SPMD
    // groups on one node do not collide across stages.
    const std::shared_ptr<ray_utils::ClusterPortRegistry> port_registry =
        std::make_shared<ray_utils::ClusterPortRegistry>();
    for (std::size_t idx = 0; idx < num_stages; ++idx) {
        const PipelineStageSpec& stage = pipeline_spec.stages[idx];
        if (!stage.spec.has_slots_per_actor) {
            throw std::logic_error("slots_per_actor is None (upstream assert, line 615)");  // line 615
        }
        // make_actor_pool_stage_from_stage_spec (specs.py 538-): the asserts and the stage name.
        const private_::ActorPoolStageParams stage_params = private_::make_actor_pool_stage_params(
            config, stage.spec, static_cast<long long>(idx), static_cast<double>(stage.required_resources.gpus),
            static_cast<long long>(stage.stage_batch_size));
        // actor_pool.PoolParams (line 617) and stage.Params (specs.py 555-575).
        const ray_utils::PoolParams pool_params = stage_pool_params(config, stage);
        pools.emplace_back(new ray_utils::ActorPool(
            stage_params.name, static_cast<std::size_t>(stage.spec.slots_per_actor),
            static_cast<std::size_t>(stage.stage_batch_size), pool_params, runtime, clock));
        pools.back()->set_cluster_port_registry(port_registry);
        loop_pools.emplace_back(new LoopPool(*pools.back(), allocator));
        pool_views.push_back(pools.back().get());
    }
    std::vector<ActorPoolInterface*> pool_ifaces;
    pool_ifaces.reserve(num_stages);
    for (const std::unique_ptr<LoopPool>& pool : loop_pools) {
        pool_ifaces.push_back(pool.get());
    }

    // Stage finish flags (line 633).
    std::vector<bool> stage_is_dones(num_stages, false);

    // Rate limiters (lines 635-636) and the autoscaler (lines 643-648).
    if (mode.autoscale_interval_s == 0.0) {
        throw std::domain_error("float division by zero (1.0 / autoscale_interval_s, line 635)");
    }
    RateLimitChecker autoscale_rate_limiter(1.0 / mode.autoscale_interval_s, clock);
    RateLimiter rate_limiter(kMaxMainLoopRateHz, clock, hooks.sleep);
    Autoscaler autoscaler(allocator, pipeline_spec, cluster_resources, clock, hooks.executor);

    long long round = 0;
    // This is the loop which does all the interesting stuff (line 658).
    while (true) {
        // Apply autoscale results if they are ready (line 662).
        autoscaler.apply_autoscale_result_if_ready(pool_ifaces);

        // Delete all the actors first, for the unfinished stages (lines 667-669).
        for (std::size_t idx = 0; idx < num_stages; ++idx) {
            if (!stage_is_dones[idx]) {
                loop_pools[idx]->delete_worker_groups();
            }
        }

        // Update all the pools, for the unfinished stages (lines 672-674).
        for (std::size_t idx = 0; idx < num_stages; ++idx) {
            if (!stage_is_dones[idx]) {
                loop_pools[idx]->update();
            }
        }

        // Handle scaling the actor pools (lines 679-680).
        if (autoscale_rate_limiter.can_call()) {
            autoscaler.start_autoscale_calculation(pool_ifaces, stage_is_dones);
        }

        // Grab stats from the pools (line 684). The metadata of every pool is taken, finished or not.
        std::vector<std::vector<TaskResultMetadata>> pool_extra_metadatas(num_stages);
        for (std::size_t idx = 0; idx < num_stages; ++idx) {
            pool_extra_metadatas[idx] = pop_all_task_metadata(*pools[idx]);
        }

        // Autoscaler measurements (line 695). The monitor update (line 686) and the loop metrics (lines 691-692)
        // only log, and are not ported.
        autoscaler.add_measurements(pool_extra_metadatas);

        // In SERVING mode, poll the source queue for new-arriving requests (lines 697-709).
        if (serving) {
            // assert pipeline_spec.serving_queues is not None (line 699)
            if (serving_queues == nullptr) {
                throw std::invalid_argument("SERVING mode needs serving_queues (upstream assert, streaming.py line 699)");
            }
            // source.get(block=False) (line 701)
            ObjectHandle new_task = 0;
            const ServingGet got = serving_queues->source->try_get(&new_task);
            if (got == ServingGet::kStop) {
                // consider a None task as a termination signal (lines 703-705): the loop ends here, before the tasks
                // are added and before the round hook, as the upstream break does.
                break;
            }
            if (got == ServingGet::kItem) {
                // input_queue.by_node_id[None].append(new_task) (line 709). extend adds one ref to the None node and
                // records no sample count, as append does.
                input_queue.extend(NodeId::none(), std::vector<ObjectHandle>(1, new_task));
            }
            // queue.Empty (line 706): nothing to do this round.
        }

        // Add tasks if needed and able (lines 714-793). Start from the back.
        for (std::size_t idx = num_stages; idx-- > 0;) {
            ray_utils::ActorPool& pool = *pools[idx];
            const long long stage_batch_size = static_cast<long long>(pipeline_spec.stages[idx].stage_batch_size);
            Queue& output_queue = queues[idx];
            const std::vector<Task> completed_tasks = pop_all_completed_tasks(pool);

            const bool is_last_stage = idx == num_stages - 1;
            const bool is_first_stage = idx == 0;
            if (is_last_stage) {
                if (serving_queues != nullptr) {
                    // The results go to the sink (lines 723-727): sink.put(ray.get(data_ref), block=True,
                    // timeout=None) for each ref of each completed task, in the order the tasks were popped. The
                    // fetch is the sink's (see ServingSink). The output queue is not filled, so the return value
                    // holds no outputs.
                    for (const Task& task : completed_tasks) {
                        for (ObjectHandle data_ref : task.task_data) {
                            serving_queues->sink->put(data_ref);
                        }
                    }
                } else if (config.return_last_stage_outputs) {
                    // The outputs are kept for the return value only when asked for (lines 728-733); otherwise
                    // they are dropped.
                    for (const Task& task : completed_tasks) {
                        output_queue.add_task(task);
                    }
                }
            } else {
                // Pass to the next stage (lines 734-736).
                for (const Task& task : completed_tasks) {
                    output_queue.add_task(task);
                }
            }

            while (true) {
                // Backpressure (lines 738-768).
                const long long num_tasks_in_progress =
                    static_cast<long long>(pool.num_used_slots() + pool.task_queue().size());
                double avg_samples_per_task = 0.0;
                const bool has_avg = output_queue.avg_samples_per_task(&avg_samples_per_task);
                double num_tasks_completed = 0.0;
                if (is_last_stage || !has_avg || avg_samples_per_task == 0.0) {
                    num_tasks_completed = 0.0;
                } else {
                    num_tasks_completed = static_cast<double>(output_queue.size()) / avg_samples_per_task;
                }

                long long next_stage_batch_size = -1;
                if (!is_last_stage) {
                    next_stage_batch_size = static_cast<long long>(pipeline_spec.stages[idx + 1].stage_batch_size);
                }

                // int(num_ready_actors * slots_per_actor * max_queued_multiplier): int product, then float.
                const long long from_actors = static_cast<long long>(
                    static_cast<double>(pool.num_ready_actors() * pool.slots_per_actor()) *
                    mode.max_queued_multiplier);
                const long long max_queued =
                    std::max(std::max(from_actors, mode.max_queued_lower_bound), next_stage_batch_size);

                if (static_cast<double>(num_tasks_in_progress) + num_tasks_completed >=
                    static_cast<double>(max_queued)) {
                    break;
                }
                Queue& queue_to_pull_from = is_first_stage ? input_queue : queues[idx - 1];
                if (queue_to_pull_from.size() == 0) {  // `if not queue_to_pull_from: break`
                    break;
                }
                // Get the next task to add to the pool.
                Task maybe_task;
                const bool has_batch = queue_to_pull_from.maybe_get_batch(stage_batch_size, rng, maybe_task);
                if (is_first_stage) {
                    // Special case the first stage because we need to pull from input_queue (lines 774-782). With no
                    // full batch, the remainder of the queue is added. The `elif maybe_task is None: break` of the
                    // upstream code is unreachable after the test above, so it is not ported.
                    Task task;
                    if (!has_batch) {
                        // maybe_get_batch(len(queue)) cannot fail: the queue is not empty.
                        queue_to_pull_from.maybe_get_batch(static_cast<long long>(queue_to_pull_from.size()), rng,
                                                           task);
                    } else {
                        task = maybe_task;
                    }
                    Task put_task;
                    put_task.origin_node_id = NodeId::none();
                    for (ObjectHandle value : task.task_data) {
                        put_task.task_data.push_back(hooks.put ? hooks.put(value) : value);  // ray.put(x)
                    }
                    pool.add_task(put_task);
                } else {
                    // Pull from the previous stage's queue (lines 784-793). A remainder is added once the previous
                    // stage is done.
                    Task task;
                    if (!has_batch && stage_is_dones[idx - 1]) {
                        queue_to_pull_from.maybe_get_batch(static_cast<long long>(queue_to_pull_from.size()), rng,
                                                           task);
                    } else if (!has_batch) {
                        break;  // There are not enough samples to fill the batch.
                    } else {
                        task = maybe_task;
                    }
                    pool.add_task(task);
                }
            }
        }

        // Determine if any stages are finished. A stage that is done is stopped (lines 798-814). A pool can never
        // become "undone", so the scan stops at the first stage that is not done.
        for (std::size_t idx = 0; idx < num_stages; ++idx) {
            // In SERVING mode no stage is ever marked done: upstream breaks at the first stage (lines 799-801).
            if (serving) {
                break;
            }
            if (stage_is_dones[idx]) {
                continue;
            }
            bool is_done = false;
            if (idx == 0) {
                // Special case the first task.
                is_done = input_queue.size() == 0 && !pools[idx]->has_work_or_completed();
            } else {
                is_done = stage_is_dones[idx - 1] && queues[idx - 1].size() == 0 && !pools[idx]->has_work_or_completed();
            }
            if (is_done) {
                stage_is_dones[idx] = true;
                loop_pools[idx]->stop();
            } else {
                break;
            }
        }

        // Handle finishing the pipeline (lines 817-819).
        if (all_true(stage_is_dones)) {
            break;
        }

        // Rate limit the loop (line 821), then the round hook, which stands for the end of the round.
        rate_limiter.sleep();
        if (hooks.on_round_end) {
            const RoundView view{round,
                                 stage_is_dones,
                                 input_queue,
                                 queues,
                                 pool_views,
                                 allocator,
                                 autoscaler.has_pending_calculation()};
            hooks.on_round_end(view);
        }
        ++round;
    }

    // Return the outputs of the last stage (lines 829-832).
    PipelineResult result;
    if (config.return_last_stage_outputs) {
        if (num_stages == 0) {
            throw std::out_of_range("list index out of range (queues[-1] of an empty pipeline, line 830)");
        }
        result.has_outputs = true;
        result.outputs = queues.back().get_all_samples();
    }
    return result;
}

}  // namespace streaming
}  // namespace pipelines
}  // namespace cosmos_xenna
}  // namespace curator
