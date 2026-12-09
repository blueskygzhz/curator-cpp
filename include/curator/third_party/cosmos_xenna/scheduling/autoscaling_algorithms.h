#ifndef CURATOR_THIRD_PARTY_COSMOS_XENNA_SCHEDULING_AUTOSCALING_ALGORITHMS_H
#define CURATOR_THIRD_PARTY_COSMOS_XENNA_SCHEDULING_AUTOSCALING_ALGORITHMS_H

// Port of cosmos-xenna v0.2.0 src/pipelines/private/scheduling/autoscaling_algorithms.rs, everything before its
// #[cfg(test)] module (lines 1-1430 of the file). The checks are in tests/cosmos_xenna_autoscaling_test.cc, one
// per Rust #[test] (20 of them).
//
// Ported (same names as the Rust items, unless noted):
//   WorkerIdFactory, Estimate, Estimates, NumberOfReturnsEstimator, RateEstimatorDuration,
//   SpeedAndNumberOfReturnsEstimator, calculate_num_slots_per_worker_for_all_stages,
//   run_fragmentation_autoscaler, FragmentationBasedAutoscaler.
//   * Rust Option<f64> is OptionalDouble here (has_value false is None), as OptionalNodeId in allocator.h.
//   * The Rust #[pyfunction] run_fragmentation_autoscaler is an ordinary C++ function.
//   * The Rust private helpers (StageInternal, WorkerOrWorkerGroup, make_workers_from_problem_state,
//     calculate_input_samples_per_sample, make_workload_from_state, add_worker_fn, remove_best_worker_fn,
//     AutoscaleContext) live in autoscaling_algorithms.cc, in an anonymous namespace.
//   * The Rust #[pymethods] of FragmentationBasedAutoscaler become C++ member functions; the constructor takes
//     the defaults of the pyo3 signature (180.0 s window, 5 data points), which are also the Rust Default values.
//
// Not ported:
//   * pyo3: #[pyclass], #[pymethods], #[pyfunction], #[pyo3(signature = ...)], #[new], register_module and
//     ImportablePyModuleBuilder. The C++ constructors take the same values as the Rust new/py_new functions.
//   * serde: this file has no serde items.
//   * log::debug! and log::trace! (including debug!("Autoscaler result:...")), the format_summary and
//     AutoscalerOpMetrics helpers that only build their messages, and the timing (std::time::Instant,
//     phase_duration_s). None of them changes the returned solution.
//   * env_logger: the Rust tests in this file do not call init(), so nothing is needed for the checks.
//
// Error model:
//   * Rust panics (assert!/assert_eq!, expect, unwrap, indexing, the partial_cmp().unwrap() calls and
//     FragmentationBasedAutoscaler::autoscale before setup) are std::logic_error. A Rust Result error from
//     ClusterResources::allocate and friends (turned into a panic by expect) is rethrown as std::logic_error with
//     the expect message as prefix.
//   * The Rust `sum::<f64>()` of an iterator starts from -0.0 (checked against rustc 1.88), so the sums here also
//     start from -0.0.
//   * Rust f64::min / f64::max ignore a NaN operand, like std::fmin / std::fmax. They are used the same way.
//   * Rust `as usize` from f64 saturates: NaN and negatives give 0, values >= 2^64 give SIZE_MAX.
//
// Iteration order. The Rust code keeps the workers and worker groups in HashMap, whose iteration order is not
// defined. This port uses std::map, so iteration is in ascending key (id) order. Where the result depends on it:
//   * The deleted workers of a stage (Rust: HashMap::into_iter over workers_to_remove_map) come out in ascending
//     worker id.
//   * find_worker_group_to_delete_for_spmd_node_multiple returns the smallest id (Rust keys().next()).
//   * Ties in the fragmentation search (find_best_allocation_using_fragmentation_gradient_descent and
//     find_worker_to_delete_using_fragmentation_gradient_descent) go to the smallest node or worker id; see the
//     header comment of fragmentation_allocation_algorithms.h.
//   * The node map of the cluster is also a std::map, so the node iteration order is ascending node id.
//   * Vec iteration (stages, active stages, candidates, donors) is in index order in both languages. Rust
//     min_by returns the first of equal minima, and sort_by is stable; the C++ std::stable_sort and a first-match
//     minimum loop reproduce both.

#include <cstddef>
#include <cstdint>
#include <deque>
#include <map>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "curator/third_party/cosmos_xenna/scheduling/data_structures.h"
#include "curator/third_party/cosmos_xenna/scheduling/fragmentation_allocation_algorithms.h"
#include "curator/third_party/cosmos_xenna/scheduling/resources.h"

namespace curator {
namespace cosmos_xenna {
namespace scheduling {

// Rust Option<f64>: has_value false is None.
struct OptionalDouble {
    bool has_value = false;
    double value = 0.0;

    static OptionalDouble some(double v) {
        OptionalDouble out;
        out.has_value = true;
        out.value = v;
        return out;
    }
    static OptionalDouble none() { return OptionalDouble(); }
};

// Generates unique worker IDs for new worker allocations. The IDs are the decimal count, starting from "0".
// Rust WorkerIdFactory (the pyo3 class is not ported).
class WorkerIdFactory {
public:
    WorkerIdFactory() = default;

    // Rust make_new_id: returns the current count as a string and increments it.
    std::string make_new_id();

private:
    std::size_t count_ = 0;
};

// Speed and number of returns for one stage. Rust Estimate (pyo3 class not ported).
struct Estimate {
    OptionalDouble batches_per_second_per_worker;
    OptionalDouble num_returns_per_batch;

    Estimate() = default;
    // Rust Estimate::new.
    Estimate(OptionalDouble batches_per_second, OptionalDouble returns_per_batch)
        : batches_per_second_per_worker(batches_per_second), num_returns_per_batch(returns_per_batch) {}
};

// The estimates of all stages. Rust Estimates (pyo3 class not ported).
struct Estimates {
    std::vector<Estimate> stages;
};

// Rolling window estimate of the number of returns of the tasks of one stage.
// Rust NumberOfReturnsEstimator: events are (start time, num_returns); an event is removed when it is older than
// window_duration, but only while more than min_num_events events are kept.
class NumberOfReturnsEstimator {
public:
    NumberOfReturnsEstimator(double window_duration, std::size_t min_num_events);

    // Rust update: appends the event and removes old events relative to current_time.
    void update(std::uint32_t num_returns, double current_time);
    // Rust maybe_get_average_num_returns: the mean of the stored events, or none when there are none.
    OptionalDouble maybe_get_average_num_returns(double now);

private:
    void remove_old(double now);

    double window_duration_;
    std::size_t min_num_events_;
    std::deque<std::pair<double, std::uint32_t>> events_;
};

// Rolling window estimate of the processing rate (tasks per second) of one stage.
// Rust RateEstimatorDuration: events are (start time, duration), with the same removal rule as above.
class RateEstimatorDuration {
public:
    RateEstimatorDuration(double window_duration, std::size_t min_num_events);

    // Rust update(duration, start_time).
    void update(double duration, double start_time);
    // Rust maybe_get_rate: 1 / mean duration, or none when there are no events or the mean is not positive.
    OptionalDouble maybe_get_rate(double now);

private:
    void remove_old(double now);

    double window_duration_;
    std::size_t min_num_events_;
    std::deque<std::pair<double, double>> events_;
};

// Speed and returns estimates for all stages, keeping the last valid value of each stage.
// Rust SpeedAndNumberOfReturnsEstimator (the Rust doc says the default window is 3 minutes; the caller chooses it).
class SpeedAndNumberOfReturnsEstimator {
public:
    SpeedAndNumberOfReturnsEstimator(std::size_t num_stages, double window_duration, std::size_t min_num_events);

    // Rust update_with_measurements: one stage at a time, up to the shortest of the measurement list and the
    // estimator lists (Rust itertools::izip!).
    void update_with_measurements(const Measurements& measurements);
    // Rust get_estimates: refreshes the last valid values from the windows, then returns them.
    Estimates get_estimates(double now);
    // Rust get_last_valid_estimates: calls get_estimates and returns the last valid values.
    Estimates get_last_valid_estimates(double now);

private:
    std::vector<RateEstimatorDuration> speed_estimators_;
    std::vector<NumberOfReturnsEstimator> num_returns_estimators_;
    std::vector<OptionalDouble> last_valid_speeds_;
    std::vector<OptionalDouble> last_valid_num_returns_;
};

// Desired slots per worker for each stage, from the current speeds. Rust calculate_num_slots_per_worker_for_all_stages.
// Returns current_slots unchanged if any stage has no speed. Panics (std::logic_error) if the lists differ in length.
std::vector<std::size_t> calculate_num_slots_per_worker_for_all_stages(
    const std::vector<std::size_t>& num_workers, const std::vector<std::size_t>& current_slots,
    const std::vector<OptionalDouble>& last_valid_speeds, double min_scheduling_algorithm_rate_hz,
    std::size_t min_slots);

// Runs the fragmentation-based autoscaling algorithm and returns the workers to add or delete per stage and the
// desired slots per worker. Rust run_fragmentation_autoscaler (its phases and rules are documented in the .cc file).
// The problem and the state are not modified. worker_id_factory is advanced by one id per new worker.
Solution run_fragmentation_autoscaler(const Problem& problem, const ProblemState& state, const Estimates& estimates,
                                      double overallocation_target, WorkerIdFactory& worker_id_factory);

// The scheduler-facing autoscaler: it keeps the speed estimates and the problem given to setup().
// Rust FragmentationBasedAutoscaler (the pyo3 class is not ported).
class FragmentationBasedAutoscaler {
public:
    // Rust #[new] with the pyo3 defaults: window 180 seconds, 5 data points (Rust Default gives the same).
    explicit FragmentationBasedAutoscaler(double speed_estimation_window_duration_s = 180.0,
                                          std::size_t speed_estimation_min_data_points = 5);

    // Rust name.
    std::string name() const;
    // Rust setup: stores a copy of the problem and creates the speed estimator for its stages.
    void setup(const Problem& problem);
    // Rust update_with_measurements. The time argument is unused, as in Rust.
    void update_with_measurements(double time, const Measurements& measurements);
    // Rust autoscale. Throws std::logic_error if setup() has not been called.
    Solution autoscale(double current_time, const ProblemState& state);

private:
    WorkerIdFactory worker_id_factory_;
    double speed_estimation_window_duration_s_;
    std::size_t speed_estimation_min_data_points_;
    std::unique_ptr<SpeedAndNumberOfReturnsEstimator> speed_calculator_;
    std::unique_ptr<Problem> problem_;
};

}  // namespace scheduling
}  // namespace cosmos_xenna
}  // namespace curator

#endif
