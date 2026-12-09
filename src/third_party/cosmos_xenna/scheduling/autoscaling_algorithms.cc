// Port of cosmos-xenna v0.2.0 src/pipelines/private/scheduling/autoscaling_algorithms.rs (lines 1-1430). See the header
// for the list of ported items, the skipped parts (pyo3, serde, log output, timers) and the iteration-order choices.

#include "curator/third_party/cosmos_xenna/scheduling/autoscaling_algorithms.h"

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <map>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace curator {
namespace cosmos_xenna {
namespace scheduling {

namespace {

// --------------------
// Rust helpers
// --------------------

// Rust `x.partial_cmp(&y).unwrap()` as -1, 0 or 1. Panics (logic_error) on NaN, as unwrap does.
int partial_cmp_unwrap(double a, double b) {
    if (std::isnan(a) || std::isnan(b)) {
        throw std::logic_error("partial_cmp().unwrap() called on NaN");
    }
    if (a < b) {
        return -1;
    }
    return a > b ? 1 : 0;
}

// Rust `x as usize` for an f64: NaN and negative values give 0, values at or above the top of the range give the max.
std::size_t f64_to_usize_saturating(double x) {
    if (std::isnan(x) || x <= 0.0) {
        return 0;
    }
    if (x >= static_cast<double>(std::numeric_limits<std::size_t>::max())) {
        return std::numeric_limits<std::size_t>::max();
    }
    return static_cast<std::size_t>(x);
}

// Rust Option::expect on a value.
double expect_value(const OptionalDouble& value, const char* message) {
    if (!value.has_value) {
        throw std::logic_error(message);
    }
    return value.value;
}

// Rust HashMap::get_mut(..).expect(..) / HashMap::get(..).unwrap() on a stage-keyed map.
template <typename V>
V& expect_entry(std::map<std::string, V>& map, const std::string& key, const char* what) {
    auto it = map.find(key);
    if (it == map.end()) {
        throw std::logic_error(std::string(what) + ": " + key);
    }
    return it->second;
}

template <typename V>
const V& expect_entry(const std::map<std::string, V>& map, const std::string& key, const char* what) {
    auto it = map.find(key);
    if (it == map.end()) {
        throw std::logic_error(std::string(what) + ": " + key);
    }
    return it->second;
}

// Rust HashMap::remove(&key).unwrap_or_default(): removes the entry and returns its value, or an empty value.
template <typename Container>
Container take_or_default(std::map<std::string, Container>& map, const std::string& key) {
    auto it = map.find(key);
    if (it == map.end()) {
        return Container();
    }
    Container out = std::move(it->second);
    map.erase(it);
    return out;
}

// Runs a cluster operation whose Rust form is `.expect(what)`: any failure becomes a logic_error (a panic).
template <typename Fn>
void expect_ok(const char* what, Fn fn) {
    try {
        fn();
    } catch (const std::exception& error) {
        throw std::logic_error(std::string(what) + ": " + error.what());
    }
}

// --------------------
// Helper structures and functions
// --------------------

// Per-stage working copy used by the algorithm (Rust StageInternal).
struct StageInternal {
    std::string name;
    std::size_t current_workers = 0;
    OptionalDouble speed_per_worker;
    std::size_t stage_batch_size = 0;
    OptionalDouble num_returns_per_batch;
    OptionalDouble num_input_samples_per_sample;
    WorkerShape shape;
    bool has_requested_num_workers = false;
    std::size_t requested_num_workers = 0;
    bool is_finished = false;

    explicit StageInternal(WorkerShape stage_shape) : shape(stage_shape) {}

    double throughput() const {
        const double s = expect_value(speed_per_worker, "speed_per_worker is None");
        const double k = expect_value(num_input_samples_per_sample, "num_input_samples_per_sample is None");
        return static_cast<double>(current_workers) * s / k * static_cast<double>(stage_batch_size);
    }

    double throughput_if_one_removed() const {
        const double s = expect_value(speed_per_worker, "speed_per_worker is None");
        const double k = expect_value(num_input_samples_per_sample, "num_input_samples_per_sample is None");
        const std::size_t workers = current_workers > 0 ? current_workers - 1 : 0;  // saturating_sub(1)
        return static_cast<double>(workers) * s / k * static_cast<double>(stage_batch_size);
    }

    double throughput_if_one_added() const {
        const double s = expect_value(speed_per_worker, "speed_per_worker is None");
        const double k = expect_value(num_input_samples_per_sample, "num_input_samples_per_sample is None");
        return static_cast<double>(current_workers + 1) * s / k * static_cast<double>(stage_batch_size);
    }
};

// Rust WorkerOrWorkerGroup: exactly one of the two is used, selected by is_group.
struct WorkerOrWorkerGroup {
    bool is_group = false;
    Worker worker;
    WorkerGroup group;
};

std::vector<WorkerOrWorkerGroup> make_workers_from_problem_state(const Problem& problem, const ProblemState& state) {
    std::vector<WorkerOrWorkerGroup> out;
    if (problem.stages.size() != state.stages.size()) {
        throw std::logic_error("assertion failed: problem.stages.len() == state.stages.len()");
    }
    for (std::size_t i = 0; i < problem.stages.size(); ++i) {
        const ProblemStage& stage = problem.stages[i];
        for (const ProblemWorkerGroupState& w : state.stages[i].worker_groups) {
            WorkerOrWorkerGroup item;
            if (stage.worker_shape.kind() == WorkerShape::Kind::SpmdNodeMultiple) {
                item.is_group = true;
                item.group = w.to_worker_group(stage.name);
            } else {
                item.worker = w.to_worker(stage.name);
            }
            out.push_back(item);
        }
    }
    return out;
}

// Rust calculate_input_samples_per_sample: samples of stage i's input per output sample of the pipeline.
std::vector<double> calculate_input_samples_per_sample(const std::vector<std::size_t>& stage_batch_sizes,
                                                       const std::vector<double>& num_returns_per_batch) {
    std::vector<double> out;
    out.reserve(stage_batch_sizes.size());
    double acc = 1.0;
    for (std::size_t i = 0; i < stage_batch_sizes.size(); ++i) {
        if (i == 0) {
            out.push_back(1.0);
        } else {
            if (i - 1 >= num_returns_per_batch.size()) {
                throw std::logic_error("index out of bounds: num_returns_per_batch");
            }
            const double prev = num_returns_per_batch[i - 1];
            const double denom = static_cast<double>(stage_batch_sizes[i - 1]);
            if (denom > 0.0) {
                acc *= prev / denom;
            }
            out.push_back(acc);
        }
    }
    return out;
}

// Rust make_workload_from_state: each stage's frequency is its share of the requested (or current) workers.
Workload make_workload_from_state(const ProblemState& state, const Problem& problem) {
    std::size_t total_requested = 0;
    std::vector<std::size_t> per_stage_requested;
    per_stage_requested.reserve(problem.stages.size());
    const std::size_t paired = std::min(problem.stages.size(), state.stages.size());  // Rust zip
    for (std::size_t i = 0; i < paired; ++i) {
        const std::size_t n = state.stages[i].num_workers();
        const ProblemStage& stage = problem.stages[i];
        const std::size_t req = stage.has_requested_num_workers ? stage.requested_num_workers : n;
        per_stage_requested.push_back(req);
        total_requested += req;
    }

    Workload workload;
    if (total_requested == 0) {
        const float freq = problem.stages.empty() ? 0.0f : 1.0f / static_cast<float>(problem.stages.size());
        for (const ProblemStage& s : problem.stages) {
            workload.stages.push_back(Stage(freq, s.worker_shape));
        }
        return workload;
    }

    for (std::size_t i = 0; i < per_stage_requested.size(); ++i) {  // Rust zip with problem.stages
        const float frequency = static_cast<float>(per_stage_requested[i]) / static_cast<float>(total_requested);
        workload.stages.push_back(Stage(frequency, problem.stages[i].worker_shape));
    }
    return workload;
}

// Shared state between the add and remove functions (Rust AutoscaleContext).
struct AutoscaleContext {
    ClusterResources cluster;
    WorkerIdFactory& worker_id_factory;
    std::map<std::string, std::vector<Worker>> workers_to_add_map;
    std::map<std::string, std::map<std::string, Worker>> workers_to_remove_map;
    std::map<std::string, std::vector<WorkerGroup>> worker_groups_to_add_map;
    std::map<std::string, std::vector<WorkerGroup>> worker_groups_to_remove_map;
    std::map<std::string, std::map<std::string, Worker>> current_workers_per_stage;
    std::map<std::string, std::map<std::string, WorkerGroup>> current_worker_groups_per_stage;

    AutoscaleContext(ClusterResources cluster_resources, WorkerIdFactory& factory)
        : cluster(std::move(cluster_resources)), worker_id_factory(factory) {}
};

// Tries to add one worker to the stage, using the fragmentation-aware search, and records the change in c.
// Returns false when nothing fits (Rust add_worker_fn).
bool add_worker_fn(StageInternal& stage, const Workload& workload_estimate, float worker_reuse_fragmentation_equivalent,
                   AutoscaleContext& c) {
    bool ok = false;
    if (stage.shape.kind() == WorkerShape::Kind::SpmdNodeMultiple) {
        // SPMDNodeMultiple is a special case and goes through a different code path.
        // TODO (from Rust): pipe in worker_groups_to_remove_map so that workers can be reused.
        const SpmdNodeMultiple shape = stage.shape.spmd_node_multiple();
        const SpmdNodeMultipleAllocation result = find_best_allocation_for_spmd_node_multiple(c.cluster, shape);
        if (!result.worker_allocations.empty()) {
            ok = true;
            WorkerGroup worker_group;
            worker_group.id = c.worker_id_factory.make_new_id();
            worker_group.stage_name = stage.name;
            worker_group.allocations = result.worker_allocations;
            expect_ok("allocate worker group", [&] { c.cluster.allocate_multiple(worker_group.allocations); });
            expect_entry(c.current_worker_groups_per_stage, stage.name, "stage exists")[worker_group.id] = worker_group;
            expect_entry(c.worker_groups_to_add_map, stage.name, "stage exists").push_back(worker_group);
            stage.current_workers += 1;
        }
    } else {
        // Workers removed earlier in this run are candidates for reuse.
        const std::map<std::string, Worker>& reusable_workers =
            expect_entry(c.workers_to_remove_map, stage.name, "stage exists");
        const FragmentationAllocationResult allocation = find_best_allocation_using_fragmentation_gradient_descent(
            c.cluster, workload_estimate, stage.shape, &reusable_workers, worker_reuse_fragmentation_equivalent);
        if (allocation.did_allocate) {
            if (allocation.has_reused_worker) {
                // Reuse a previously deleted worker.
                const Worker reused = allocation.reused_worker;
                expect_ok("re-allocate reused worker", [&] { c.cluster.allocate(reused.allocation); });
                expect_entry(c.current_workers_per_stage, stage.name, "stage exists")[reused.id] = reused;
                expect_entry(c.workers_to_remove_map, stage.name, "stage exists").erase(reused.id);
                stage.current_workers += 1;
                ok = true;
            } else if (allocation.has_resources) {
                // Fresh allocation.
                const Worker worker(c.worker_id_factory.make_new_id(), stage.name, allocation.resources);
                expect_ok("allocate worker", [&] { c.cluster.allocate(worker.allocation); });
                expect_entry(c.current_workers_per_stage, stage.name, "stage exists")[worker.id] = worker;
                c.workers_to_add_map[stage.name].push_back(worker);
                stage.current_workers += 1;
                ok = true;
            }
        }
    }
    return ok;
}

// Removes the worker whose deletion changes the fragmentation least, and updates the bookkeeping in c
// (Rust remove_best_worker_fn).
void remove_best_worker_fn(StageInternal& stage, const Workload& workload_estimate, AutoscaleContext& c) {
    if (stage.shape.kind() == WorkerShape::Kind::SpmdNodeMultiple) {
        // SPMDNodeMultiple is a special case and goes through a different code path.
        const SpmdNodeMultiple shape = stage.shape.spmd_node_multiple();
        const std::map<std::string, WorkerGroup>& worker_groups =
            expect_entry(c.current_worker_groups_per_stage, stage.name, "stage exists");
        const std::string chosen_worker_id =
            find_worker_group_to_delete_for_spmd_node_multiple(c.cluster, shape, worker_groups);
        std::map<std::string, WorkerGroup>& groups = expect_entry(c.current_worker_groups_per_stage, stage.name,
                                                                  "stage exists");
        auto it = groups.find(chosen_worker_id);
        if (it == groups.end()) {
            throw std::logic_error("worker group exists: " + chosen_worker_id);
        }
        const WorkerGroup worker_group = it->second;
        groups.erase(it);
        expect_ok("release worker group", [&] { c.cluster.release_allocations(worker_group.allocations); });
        expect_entry(c.worker_groups_to_remove_map, stage.name, "stage exists").push_back(worker_group);
    } else {
        // The Rust code also removes the chosen id from the stage map a second time after this point. That second
        // removal is a no-op, so it is not repeated here.
        std::map<std::string, Worker>& worker_map = expect_entry(c.current_workers_per_stage, stage.name,
                                                                 "stage exists");
        const std::string chosen_worker_id =
            find_worker_to_delete_using_fragmentation_gradient_descent(c.cluster, workload_estimate, worker_map);
        auto it = worker_map.find(chosen_worker_id);
        if (it == worker_map.end()) {
            throw std::logic_error("worker exists: " + chosen_worker_id);
        }
        const Worker worker = it->second;
        expect_ok("release worker", [&] { c.cluster.release_allocation(worker.allocation); });
        expect_entry(c.workers_to_remove_map, stage.name, "stage exists")[worker.id] = worker;
        worker_map.erase(chosen_worker_id);
    }

    stage.current_workers = stage.current_workers > 0 ? stage.current_workers - 1 : 0;  // saturating_sub(1)
}

}  // namespace

// --------------------
// Estimators
// --------------------

std::string WorkerIdFactory::make_new_id() {
    std::string id = std::to_string(count_);
    ++count_;
    return id;
}

NumberOfReturnsEstimator::NumberOfReturnsEstimator(double window_duration, std::size_t min_num_events)
    : window_duration_(window_duration), min_num_events_(min_num_events) {}

void NumberOfReturnsEstimator::remove_old(double now) {
    while (!events_.empty()) {
        const double t = events_.front().first;
        const bool is_too_old = now - t > window_duration_;
        const bool can_remove_based_on_count = events_.size() > min_num_events_;
        if (is_too_old && can_remove_based_on_count) {
            events_.pop_front();
        } else {
            break;
        }
    }
}

void NumberOfReturnsEstimator::update(std::uint32_t num_returns, double current_time) {
    events_.emplace_back(current_time, num_returns);
    remove_old(current_time);
}

OptionalDouble NumberOfReturnsEstimator::maybe_get_average_num_returns(double now) {
    remove_old(now);
    if (events_.empty()) {
        return OptionalDouble::none();
    }
    // Rust f64 Sum starts from -0.0.
    double sum = -0.0;
    for (const auto& event : events_) {
        sum += static_cast<double>(event.second);
    }
    return OptionalDouble::some(sum / static_cast<double>(events_.size()));
}

RateEstimatorDuration::RateEstimatorDuration(double window_duration, std::size_t min_num_events)
    : window_duration_(window_duration), min_num_events_(min_num_events) {}

void RateEstimatorDuration::remove_old(double now) {
    while (!events_.empty()) {
        const double t = events_.front().first;
        const bool is_too_old = now - t > window_duration_;
        const bool can_remove_based_on_count = events_.size() > min_num_events_;
        if (is_too_old && can_remove_based_on_count) {
            events_.pop_front();
        } else {
            break;
        }
    }
}

void RateEstimatorDuration::update(double duration, double start_time) {
    events_.emplace_back(start_time, duration);
    remove_old(start_time);
}

OptionalDouble RateEstimatorDuration::maybe_get_rate(double now) {
    remove_old(now);
    if (events_.empty()) {
        return OptionalDouble::none();
    }
    // Rust f64 Sum starts from -0.0.
    double sum = -0.0;
    for (const auto& event : events_) {
        sum += event.second;
    }
    const double mean_duration = sum / static_cast<double>(events_.size());
    if (mean_duration <= 0.0) {
        return OptionalDouble::none();
    }
    return OptionalDouble::some(1.0 / mean_duration);
}

SpeedAndNumberOfReturnsEstimator::SpeedAndNumberOfReturnsEstimator(std::size_t num_stages, double window_duration,
                                                                   std::size_t min_num_events) {
    speed_estimators_.reserve(num_stages);
    num_returns_estimators_.reserve(num_stages);
    for (std::size_t i = 0; i < num_stages; ++i) {
        speed_estimators_.emplace_back(window_duration, min_num_events);
        num_returns_estimators_.emplace_back(window_duration, min_num_events);
    }
    last_valid_speeds_.assign(num_stages, OptionalDouble::none());
    last_valid_num_returns_.assign(num_stages, OptionalDouble::none());
}

void SpeedAndNumberOfReturnsEstimator::update_with_measurements(const Measurements& measurements) {
    const std::size_t count = std::min(measurements.stages.size(),
                                       std::min(speed_estimators_.size(), num_returns_estimators_.size()));
    for (std::size_t i = 0; i < count; ++i) {
        for (const TaskMeasurement& m : measurements.stages[i].task_measurements) {
            speed_estimators_[i].update(m.duration(), m.start_time);
            num_returns_estimators_[i].update(m.num_returns, m.start_time);
        }
    }
}

Estimates SpeedAndNumberOfReturnsEstimator::get_estimates(double now) {
    std::vector<OptionalDouble> maybe_speeds;
    maybe_speeds.reserve(speed_estimators_.size());
    for (RateEstimatorDuration& s : speed_estimators_) {
        maybe_speeds.push_back(s.maybe_get_rate(now));
    }
    std::vector<OptionalDouble> maybe_returns;
    maybe_returns.reserve(num_returns_estimators_.size());
    for (NumberOfReturnsEstimator& e : num_returns_estimators_) {
        maybe_returns.push_back(e.maybe_get_average_num_returns(now));
    }
    const std::size_t count = std::min(maybe_speeds.size(), maybe_returns.size());
    for (std::size_t i = 0; i < count; ++i) {
        if (maybe_speeds[i].has_value) {
            last_valid_speeds_[i] = maybe_speeds[i];
        }
        if (maybe_returns[i].has_value) {
            last_valid_num_returns_[i] = maybe_returns[i];
        }
    }

    Estimates out;
    const std::size_t stages = std::min(last_valid_speeds_.size(), last_valid_num_returns_.size());
    out.stages.reserve(stages);
    for (std::size_t i = 0; i < stages; ++i) {
        out.stages.push_back(Estimate(last_valid_speeds_[i], last_valid_num_returns_[i]));
    }
    return out;
}

Estimates SpeedAndNumberOfReturnsEstimator::get_last_valid_estimates(double now) {
    // Refresh the last valid values, then return them.
    get_estimates(now);
    Estimates out;
    const std::size_t stages = std::min(last_valid_speeds_.size(), last_valid_num_returns_.size());
    out.stages.reserve(stages);
    for (std::size_t i = 0; i < stages; ++i) {
        out.stages.push_back(Estimate(last_valid_speeds_[i], last_valid_num_returns_[i]));
    }
    return out;
}

// --------------------
// Slots
// --------------------

std::vector<std::size_t> calculate_num_slots_per_worker_for_all_stages(
    const std::vector<std::size_t>& num_workers, const std::vector<std::size_t>& current_slots,
    const std::vector<OptionalDouble>& last_valid_speeds, double min_scheduling_algorithm_rate_hz,
    std::size_t min_slots) {
    if (num_workers.size() != current_slots.size()) {
        throw std::logic_error("assertion failed: num_workers.len() == current_slots.len()");
    }
    if (num_workers.size() != last_valid_speeds.size()) {
        throw std::logic_error("assertion failed: num_workers.len() == last_valid_speeds.len()");
    }

    for (const OptionalDouble& speed : last_valid_speeds) {
        if (!speed.has_value) {
            return current_slots;
        }
    }
    if (num_workers.empty()) {
        return std::vector<std::size_t>();
    }

    const double infinity = std::numeric_limits<double>::infinity();
    // Rust: fold(INFINITY, min) then .min(0.0_f64.max(INFINITY)); the second min is a no-op, kept for parity.
    double pipeline_speed = infinity;
    for (std::size_t i = 0; i < num_workers.size(); ++i) {
        const double stage_speed = static_cast<double>(num_workers[i]) * last_valid_speeds[i].value;
        pipeline_speed = std::fmin(pipeline_speed, stage_speed);
    }
    pipeline_speed = std::fmin(pipeline_speed, std::fmax(0.0, infinity));
    pipeline_speed = std::isfinite(pipeline_speed) ? pipeline_speed : 0.0;
    const double num_tasks_per_slowest_loop =
        min_scheduling_algorithm_rate_hz > 0.0 ? pipeline_speed * (1.0 / min_scheduling_algorithm_rate_hz) : 0.0;

    std::vector<std::size_t> out;
    out.reserve(num_workers.size());
    for (std::size_t i = 0; i < num_workers.size(); ++i) {
        const std::size_t nw = num_workers[i];
        const std::size_t current = current_slots[i];
        const double total_slots_needed = num_tasks_per_slowest_loop;
        const std::size_t slots_needed_per_worker =
            nw > 0 ? f64_to_usize_saturating(std::ceil((2.0 * total_slots_needed) / static_cast<double>(nw)))
                   : current;
        out.push_back(std::max(std::max(slots_needed_per_worker, current), min_slots));
    }
    return out;
}

// --------------------
// Main algorithm
// --------------------

Solution run_fragmentation_autoscaler(const Problem& problem, const ProblemState& state, const Estimates& estimates,
                                      double overallocation_target, WorkerIdFactory& worker_id_factory) {
    // Build a cluster snapshot and seed it with the current workers, so that later add/remove operations respect
    // the existing placement and fragmentation.
    ClusterResources cluster = problem.cluster_resources;
    std::map<std::string, std::map<std::string, Worker>> current_workers_per_stage;
    std::map<std::string, std::map<std::string, WorkerGroup>> current_worker_groups_per_stage;
    // Every stage gets an entry in both maps.
    for (const ProblemStage& s : problem.stages) {
        current_workers_per_stage[s.name];
        current_worker_groups_per_stage[s.name];
    }
    // Seed with the existing workers.
    for (const WorkerOrWorkerGroup& w : make_workers_from_problem_state(problem, state)) {
        if (w.is_group) {
            expect_ok("allocate existing worker", [&] { cluster.allocate_multiple(w.group.allocations); });
            expect_entry(current_worker_groups_per_stage, w.group.stage_name, "stage exists")[w.group.id] = w.group;
        } else {
            expect_ok("allocate existing worker", [&] { cluster.allocate(w.worker.allocation); });
            expect_entry(current_workers_per_stage, w.worker.stage_name, "stage exists")[w.worker.id] = w.worker;
        }
    }

    // Per-stage snapshot that merges the static shape/problem data, the dynamic state (current workers) and the
    // latest estimates. Rust izip!: stops at the shortest of the three lists.
    std::vector<StageInternal> stages;
    const std::size_t stage_count = std::min(problem.stages.size(),
                                             std::min(state.stages.size(), estimates.stages.size()));
    for (std::size_t i = 0; i < stage_count; ++i) {
        const ProblemStage& stage_problem = problem.stages[i];
        const ProblemStageState& stage_state = state.stages[i];
        const Estimate& stage_estimate = estimates.stages[i];
        StageInternal stage(stage_problem.worker_shape);
        stage.name = stage_problem.name;
        stage.current_workers = stage_state.num_workers();
        stage.speed_per_worker = stage_estimate.batches_per_second_per_worker;
        stage.stage_batch_size = stage_problem.stage_batch_size;
        stage.num_returns_per_batch = stage_estimate.num_returns_per_batch;
        stage.num_input_samples_per_sample = OptionalDouble::none();
        stage.has_requested_num_workers = stage_problem.has_requested_num_workers;
        stage.requested_num_workers = stage_problem.requested_num_workers;
        stage.is_finished = stage_state.is_finished;
        stages.push_back(stage);
    }

    // Guardrails: missing or invalid measurements fall back to speed 1.0 and to stage_batch_size as the returns
    // per batch, so the algorithm keeps progressing instead of stalling.
    for (StageInternal& stage : stages) {
        if (!stage.speed_per_worker.has_value) {
            stage.speed_per_worker = OptionalDouble::some(1.0);
        }
        if (!stage.num_returns_per_batch.has_value || stage.num_returns_per_batch.value <= 0.0) {
            stage.num_returns_per_batch = OptionalDouble::some(static_cast<double>(stage.stage_batch_size));
        }
    }

    // Samples of each stage's input per output sample, used to balance throughputs across stages.
    std::vector<std::size_t> stage_batch_sizes;
    stage_batch_sizes.reserve(problem.stages.size());
    for (const ProblemStage& s : problem.stages) {
        stage_batch_sizes.push_back(s.stage_batch_size);
    }
    std::vector<double> num_returns_per_batch;
    num_returns_per_batch.reserve(stages.size());
    for (const StageInternal& s : stages) {
        if (!s.num_returns_per_batch.has_value) {
            throw std::logic_error("called Option::unwrap() on a None value");
        }
        num_returns_per_batch.push_back(s.num_returns_per_batch.value);
    }
    const std::vector<double> input_samples_per_sample =
        calculate_input_samples_per_sample(stage_batch_sizes, num_returns_per_batch);
    const std::size_t samples_count = std::min(stages.size(), input_samples_per_sample.size());
    for (std::size_t i = 0; i < samples_count; ++i) {  // Rust zip
        stages[i].num_input_samples_per_sample = OptionalDouble::some(input_samples_per_sample[i]);
    }

    // Desired slots per worker, from the most recent speeds and the current worker and slot counts. It is applied to
    // the output whether workers are added or removed.
    std::vector<std::size_t> num_workers_now;
    std::vector<std::size_t> current_slots;
    num_workers_now.reserve(state.stages.size());
    current_slots.reserve(state.stages.size());
    for (const ProblemStageState& s : state.stages) {
        num_workers_now.push_back(s.num_workers());
        current_slots.push_back(s.slots_per_worker);
    }
    std::vector<OptionalDouble> last_valid_speeds;
    last_valid_speeds.reserve(estimates.stages.size());
    for (const Estimate& e : estimates.stages) {
        last_valid_speeds.push_back(e.batches_per_second_per_worker);
    }
    const std::vector<std::size_t> num_slots_per_stage = calculate_num_slots_per_worker_for_all_stages(
        num_workers_now, current_slots, last_valid_speeds, 1.0, 2);

    AutoscaleContext c(std::move(cluster), worker_id_factory);
    c.current_workers_per_stage = std::move(current_workers_per_stage);
    c.current_worker_groups_per_stage = std::move(current_worker_groups_per_stage);
    // Initialize the bookkeeping of every stage.
    for (const ProblemStage& s : problem.stages) {
        c.workers_to_add_map[s.name] = std::vector<Worker>();
        c.worker_groups_to_add_map[s.name] = std::vector<WorkerGroup>();
        c.workers_to_remove_map[s.name] = std::map<std::string, Worker>();
        c.worker_groups_to_remove_map[s.name] = std::vector<WorkerGroup>();
    }

    // Trade-off constant for the allocator search: reusing an existing worker is worth this much fragmentation.
    const float worker_reuse_fragmentation_equivalent = 10.0f;

    // Snapshot of the workload characteristics, used for donor selection and deletions.
    const Workload workload_estimate = make_workload_from_state(state, problem);

    // Phase 1: honor hard manual requests. They are fixed constraints; if they cannot be met, throw.
    for (StageInternal& stage : stages) {
        if (stage.is_finished) {
            continue;
        }
        if (stage.has_requested_num_workers) {
            const std::size_t req = stage.requested_num_workers;
            while (stage.current_workers < req) {
                if (!add_worker_fn(stage, workload_estimate, worker_reuse_fragmentation_equivalent, c)) {
                    throw std::logic_error("Unable to allocate requested workers for stage " + stage.name +
                                           ". Requested=" + std::to_string(req) +
                                           ", Current=" + std::to_string(stage.current_workers));
                }
            }
            while (stage.current_workers > req) {
                remove_best_worker_fn(stage, workload_estimate, c);
            }
        }
    }

    // Phase 2: guarantee at least one worker for every non-manual stage. Throws if one worker cannot fit.
    for (StageInternal& stage : stages) {
        if (stage.is_finished || stage.has_requested_num_workers) {
            continue;
        }
        if (stage.current_workers < 1) {
            if (!add_worker_fn(stage, workload_estimate, worker_reuse_fragmentation_equivalent, c)) {
                throw std::logic_error(
                    "Unable to allocate minimum worker for stage " + stage.name + ": requested=" +
                    std::to_string(stage.has_requested_num_workers ? stage.requested_num_workers : 0) +
                    " current=" + std::to_string(stage.current_workers) +
                    "; cluster resources: cpu=" + std::to_string(c.cluster.num_used_cpus()) + "/" +
                    std::to_string(c.cluster.num_total_cpus()) +
                    " gpu=" + std::to_string(c.cluster.num_used_gpus()) + "/" +
                    std::to_string(c.cluster.num_total_gpus()));
            }
        }
    }

    // Phase 3: max-min balancing across the active stages. Repeatedly help the slowest stage; if a direct allocation
    // fails, borrow a worker from a donor whose throughput stays above the current minimum after the removal.
    std::vector<StageInternal> active;
    for (const StageInternal& s : stages) {
        if (!s.has_requested_num_workers && s.speed_per_worker.has_value && !s.is_finished) {
            active.push_back(s);
        }
    }
    if (!active.empty()) {
        while (true) {
            // Slowest stage by estimated throughput. On equal minima the first one wins (Rust min_by).
            std::size_t min_idx = 0;
            for (std::size_t i = 1; i < active.size(); ++i) {
                if (partial_cmp_unwrap(active[i].throughput(), active[min_idx].throughput()) < 0) {
                    min_idx = i;
                }
            }
            const double min_throughput = active[min_idx].throughput();

            // First, try one more worker for the slowest stage.
            if (add_worker_fn(active[min_idx], workload_estimate, worker_reuse_fragmentation_equivalent, c)) {
                continue;
            }

            // Otherwise look for donors that can give up one worker and stay above the current minimum.
            std::vector<std::size_t> removable;
            for (std::size_t i = 0; i < active.size(); ++i) {
                if (i != min_idx && active[i].current_workers > 1 &&
                    active[i].throughput_if_one_removed() > min_throughput) {
                    removable.push_back(i);
                }
            }
            if (removable.empty()) {
                break;
            }
            // Prefer the donor that stays strongest after the removal (descending, stable on ties).
            std::stable_sort(removable.begin(), removable.end(), [&active](std::size_t ia, std::size_t ib) {
                return partial_cmp_unwrap(active[ia].throughput_if_one_removed(),
                                          active[ib].throughput_if_one_removed()) > 0;
            });
            const std::size_t donor_idx = removable[0];
            remove_best_worker_fn(active[donor_idx], workload_estimate, c);
        }
    }

    // Phase 4: controlled over-allocation. The minimum throughput at the start of the phase is the baseline; keep
    // adding workers to stages whose next-worker throughput is still below base_min * overallocation_target.
    if (!active.empty()) {
        double base_min = std::numeric_limits<double>::infinity();
        for (const StageInternal& s : active) {
            base_min = std::fmin(base_min, s.throughput());
        }
        std::vector<std::size_t> active_indices(active.size());
        for (std::size_t i = 0; i < active.size(); ++i) {
            active_indices[i] = i;
        }
        while (true) {
            std::vector<std::size_t> candidates;
            for (std::size_t i : active_indices) {
                if (active[i].throughput_if_one_added() <= base_min * overallocation_target) {
                    candidates.push_back(i);
                }
            }
            if (candidates.empty()) {
                break;
            }

            // Slower stages first (stable on ties).
            std::vector<std::size_t> sorted = candidates;
            std::stable_sort(sorted.begin(), sorted.end(), [&active](std::size_t ia, std::size_t ib) {
                return partial_cmp_unwrap(active[ia].throughput(), active[ib].throughput()) < 0;
            });

            bool allocated_any = false;
            std::vector<std::size_t> to_remove;
            for (std::size_t idx : sorted) {
                if (add_worker_fn(active[idx], workload_estimate, worker_reuse_fragmentation_equivalent, c)) {
                    allocated_any = true;
                    break;
                }
                to_remove.push_back(idx);
            }
            if (!allocated_any) {
                break;
            }
            active_indices.erase(std::remove_if(active_indices.begin(), active_indices.end(),
                                                [&to_remove](std::size_t i) {
                                                    return std::find(to_remove.begin(), to_remove.end(), i) !=
                                                           to_remove.end();
                                                }),
                                 active_indices.end());
        }
    }

    // Build the solution: the slots first, then the adds and deletes of each stage from the bookkeeping above.
    Solution out;
    out.stages.reserve(num_slots_per_stage.size());
    for (std::size_t slots : num_slots_per_stage) {
        out.stages.push_back(StageSolution(slots));
    }

    for (std::size_t idx = 0; idx < problem.stages.size(); ++idx) {
        if (idx >= out.stages.size()) {
            throw std::logic_error("index out of bounds: out.stages");
        }
        StageSolution& stage = out.stages[idx];
        const ProblemStage& stage_problem = problem.stages[idx];
        if (stage_problem.worker_shape.kind() == WorkerShape::Kind::SpmdNodeMultiple) {
            const std::vector<WorkerGroup> added = take_or_default(c.worker_groups_to_add_map, stage_problem.name);
            const std::vector<WorkerGroup> deleted =
                take_or_default(c.worker_groups_to_remove_map, stage_problem.name);
            stage.new_workers.clear();
            for (const WorkerGroup& w : added) {
                stage.new_workers.push_back(ProblemWorkerGroupState::make_from_worker_group_state(w));
            }
            stage.deleted_workers.clear();
            for (const WorkerGroup& w : deleted) {
                stage.deleted_workers.push_back(ProblemWorkerGroupState::make_from_worker_group_state(w));
            }
        } else {
            const std::vector<Worker> added = take_or_default(c.workers_to_add_map, stage_problem.name);
            const std::map<std::string, Worker> deleted_map =
                take_or_default(c.workers_to_remove_map, stage_problem.name);
            // Rust iterates the HashMap here, which has no defined order; ascending worker id is used.
            std::vector<Worker> deleted;
            deleted.reserve(deleted_map.size());
            for (const auto& entry : deleted_map) {
                deleted.push_back(entry.second);
            }
            stage.new_workers.clear();
            for (const Worker& w : added) {
                stage.new_workers.push_back(ProblemWorkerGroupState::make_from_worker_state(w));
            }
            stage.deleted_workers.clear();
            for (const Worker& w : deleted) {
                stage.deleted_workers.push_back(ProblemWorkerGroupState::make_from_worker_state(w));
            }
        }
    }
    return out;
}

// --------------------
// Public interface implementation
// --------------------

FragmentationBasedAutoscaler::FragmentationBasedAutoscaler(double speed_estimation_window_duration_s,
                                                           std::size_t speed_estimation_min_data_points)
    : worker_id_factory_(),
      speed_estimation_window_duration_s_(speed_estimation_window_duration_s),
      speed_estimation_min_data_points_(speed_estimation_min_data_points),
      speed_calculator_(),
      problem_() {}

std::string FragmentationBasedAutoscaler::name() const { return "fragmentation_based_autoscaler"; }

void FragmentationBasedAutoscaler::setup(const Problem& problem) {
    problem_.reset(new Problem(problem));
    speed_calculator_.reset(new SpeedAndNumberOfReturnsEstimator(problem.stages.size(),
                                                                 speed_estimation_window_duration_s_,
                                                                 speed_estimation_min_data_points_));
}

void FragmentationBasedAutoscaler::update_with_measurements(double /*time*/, const Measurements& measurements) {
    if (speed_calculator_) {
        speed_calculator_->update_with_measurements(measurements);
    }
}

Solution FragmentationBasedAutoscaler::autoscale(double current_time, const ProblemState& state) {
    if (!problem_) {
        throw std::logic_error("autoscaler must be setup before use");
    }
    if (!speed_calculator_) {
        throw std::logic_error("speed calculator not initialized");
    }
    Estimates estimates = speed_calculator_->get_last_valid_estimates(current_time);

    // Apply over_provision_factor when it is set and a speed estimate exists.
    const std::size_t count = std::min(estimates.stages.size(), problem_->stages.size());
    for (std::size_t i = 0; i < count; ++i) {
        const ProblemStage& stage_problem = problem_->stages[i];
        OptionalDouble& speed = estimates.stages[i].batches_per_second_per_worker;
        if (stage_problem.has_over_provision_factor && speed.has_value) {
            speed.value /= static_cast<double>(stage_problem.over_provision_factor);
        }
    }
    return run_fragmentation_autoscaler(*problem_, state, estimates, 1.5, worker_id_factory_);
}

}  // namespace scheduling
}  // namespace cosmos_xenna
}  // namespace curator
