#ifndef CURATOR_STAGES_BASE_H
#define CURATOR_STAGES_BASE_H

#include <algorithm>
#include <cmath>
#include <map>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "curator/tasks/document.h"

namespace curator {

// Port of stages/resources.py Resources.
struct Resources {
    double cpus = 1.0;
    double gpu_memory_gb = 0.0;
    double gpus = 0.0;
    // Resources.is_spmd (cosmos-xenna pipelines/private/resources.py 448): the stage runs one actor per GPU as one
    // SPMD worker group. Defaults to false; the loop reads it into the stage's shape (ray.cc, loop_pool.cc).
    bool is_spmd = false;

    Resources() = default;
    // Mirrors Resources.__post_init__: mutual exclusion plus the memory-to-fraction
    // conversion. Upstream divides by the device's memory via pynvml; this port uses
    // the upstream fallback of 24.0 GB per device so the result is deterministic.
    Resources(double cpus_, double gpu_memory_gb_, double gpus_) : cpus(cpus_), gpu_memory_gb(gpu_memory_gb_) {
        if (gpus_ > 0 && gpu_memory_gb_ > 0) {
            throw std::invalid_argument(
                "Cannot specify both gpus and gpu_memory_gb. "
                "Please use gpus for multi-GPU stages and "
                "gpu_memory_gb for single-GPU stages.");
        }
        if (gpu_memory_gb_ > 0) {
            const double per_device = 24.0;
            const double computed =
                std::max(0.1, std::round(gpu_memory_gb_ / per_device * 10.0) / 10.0);
            if (computed > 1.0) {
                throw std::invalid_argument(
                    "gpu_memory_gb is too large for a single GPU. "
                    "Please use gpus for multi-GPU stages.");
            }
            gpus = computed;
        } else {
            gpus = gpus_;
        }
    }

    bool requires_gpu() const { return gpu_memory_gb > 0 || gpus > 0; }
};

// StageInputSpec = tuple[list[str], list[str]] (required attributes, required columns).
struct StageInputSpec {
    std::vector<std::string> attrs;
    std::vector<std::string> cols;
};

// StageInputSpecs = StageInputSpec | dict[type[Task], StageInputSpec]; the dict key becomes the
// task type name in this port.
struct StageInputSpecs {
    bool is_map = false;
    StageInputSpec single;
    std::vector<std::pair<std::string, StageInputSpec>> per_task;
};

namespace stage_detail {
class StageConfig;
}

// The resources a stage declares in its config: cpus, gpus, gpu_memory_gb and is_spmd (cosmos-xenna
// Resources.is_spmd, pipelines/private/resources.py: one actor per GPU as an SPMD worker group). Every stage
// reads its resources through this function, so a declared value is always applied. Before this, TextLengthFilter
// and ExactDedup accepted cpus/gpus and dropped them. is_spmd must be a JSON boolean; with is_spmd, gpus must be an
// integer of at least 1, the check cosmos-xenna makes when it builds the worker shape (Resources.to_worker_shape).
Resources resources_from_config(const stage_detail::StageConfig& config);

// Port of stages/base.py ProcessingStage (the framework-facing surface).
class ProcessingStage {
public:
    virtual ~ProcessingStage() = default;

    virtual std::string name() const { return name_; }
    // Class-name override for repr/error messages ("Pipeline", "FakeStage", ...).
    virtual std::string class_name() const { return "ProcessingStage"; }

    // Plain upstream class attributes, instance-overridable (build() assigns them).
    bool is_source_stage = false;
    bool is_sink_stage = false;
    // stages/base.py is_resumable: whether the stage may run with Pipeline.run(checkpoint_path).
    // Stages whose input->output mapping is not source-attributable override it to false.
    bool is_resumable = true;

    virtual Resources resources() const { return Resources(); }
    virtual bool has_batch_size() const { return false; }
    virtual long long batch_size() const { return 0; }
    virtual StageInputSpecs inputs() const { return StageInputSpecs(); }
    virtual std::pair<std::vector<std::string>, std::vector<std::string>> outputs() const {
        return {{}, {}};
    }

    // Port of ProcessingStage.with_ for the portable keys (name, cpus, gpus, gpu_memory_gb,
    // batch_size); unknown keys raise like the upstream TypeError.
    virtual std::shared_ptr<ProcessingStage> with_(const std::map<std::string, std::string>& kwargs);

    // ---- Execution surface (stages/base.py process_data / setup / runtime_env) ----
    // The executors call process_data once per batch. The default raises: a stage that only
    // carries metadata (planning-only stages and the test fixtures) must not be run.
    virtual DocumentBatch process_data(DocumentBatch batch);
    // A barrier stage must see its whole input at once (deduplication, grouping by document id, ...).
    // Executors then merge every upstream output into one batch and call process_data once on it,
    // instead of handing the stage per-worker sub-batches.
    virtual bool is_barrier() const { return false; }

    // setup_on_node / setup: per-node and per-worker one-time hooks. The defaults do nothing,
    // matching ProcessingStage's no-op implementations upstream.
    virtual void setup_on_node(const std::string& node_id);
    virtual void setup(const std::string& worker_id);

    // runtime_env as a raw Ray-format JSON object fragment (empty when unset, matching the
    // upstream None). Executors forward it to the actor/worker.
    virtual std::string runtime_env() const { return ""; }

    // Worker sizing. num_workers()/num_workers_per_node() mirror the upstream methods; the
    // xenna_stage_spec()/ray_stage_spec() fragments are the raw config objects the executors
    // read their per-stage knobs from.
    virtual bool has_num_workers() const { return false; }
    virtual long long num_workers() const { return 0; }
    virtual bool has_num_workers_per_node() const { return false; }
    virtual double num_workers_per_node() const { return 0.0; }
    virtual std::string xenna_stage_spec() const { return "{}"; }
    virtual std::string ray_stage_spec() const { return "{}"; }

    std::string repr() const { return class_name(); }

protected:
    explicit ProcessingStage(std::string name) : name_(std::move(name)) {}
    void set_name(std::string name) { name_ = std::move(name); }

private:
    std::string name_;
};

// Port of stages/base.py CompositeStage.
class CompositeStage : public ProcessingStage {
public:
    // One with_ operation: stage name -> keyword arguments.
    using WithOperation = std::map<std::string, std::map<std::string, std::string>>;

protected:
    explicit CompositeStage(std::string name = "") : ProcessingStage(std::move(name)) {}

public:
    CompositeStage& with_(const WithOperation& operation) {
        with_operations_.push_back(operation);
        return *this;
    }
    virtual std::vector<std::shared_ptr<ProcessingStage>> decompose() const = 0;
    // decompose_and_apply_with(): _apply_with_ validation and application, ported verbatim.
    std::vector<std::shared_ptr<ProcessingStage>> decompose_and_apply_with();

    // Mirrors CompositeStage.inputs/outputs: delegate to the first/last decomposed stage.
    StageInputSpecs inputs() const override { return decompose().front()->inputs(); }
    std::pair<std::vector<std::string>, std::vector<std::string>> outputs() const override {
        return decompose().back()->outputs();
    }
    // Upstream ProcessingStage class attributes (resources = Resources(cpus=1.0), batch_size = 1).
    bool has_batch_size() const override { return true; }
    long long batch_size() const override { return 1; }

private:
    std::vector<WithOperation> with_operations_;
};

}  // namespace curator

#endif
