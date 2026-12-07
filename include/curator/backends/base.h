#ifndef CURATOR_BACKENDS_BASE_H
#define CURATOR_BACKENDS_BASE_H

#include <functional>
#include <memory>
#include <string>
#include <tuple>
#include <vector>

#include "curator/stages/base.h"
#include "curator/tasks/tasks.h"

namespace curator {

// Ports of the framework-facing pieces of upstream backends/base.py.

struct NodeInfo {
    std::string node_id;
};

struct WorkerMetadata {
    std::string worker_id;
    // Backend-specific allocation info has no portable representation in this port.
};

// BaseExecutor: the executor backend interface (Ray actor pool / Ray Data / Slurm / Xenna in
// upstream; backends/local.h provides the port-local sequential executor).
class BaseExecutor {
public:
    virtual ~BaseExecutor() = default;
    virtual void execute(const std::vector<std::shared_ptr<ProcessingStage>>& stages) = 0;
};

// One resumability delta: (output task_id, source id, counter delta).
using ResumabilityDelta = std::tuple<std::string, std::string, int>;

// Port of BaseStageAdapter: deterministic task_id derivation and the opt-in resumability
// counters that run once per stage on every backend.
class BaseStageAdapter {
public:
    explicit BaseStageAdapter(const ProcessingStage& stage) : stage_(stage) {}

    // _post_process_task_ids: assigns a deterministic task_id to every emitted task.
    //  - single input -> fan-out: each output is "parent_<seg>"
    //  - len(output) == len(input): positional 1:1 "parent_i_0" (sentinel slots stay aligned)
    //  - any other cardinality: random "r"-prefixed uuid (non-deterministic)
    // "seg" is get_deterministic_id() (or the positional index) for a source stage, else the
    // positional index.
    void post_process_task_ids(const std::vector<const TaskBase*>& input_tasks,
                               const std::vector<TaskBase*>& output_tasks) const;

    // _apply_resumability_counters / _source_counters: stamps _source_id, emits per-source
    // deltas through `emit`, and returns the tasks that survive (completed sources dropped at
    // source stages). `completed` lists already-completed source ids (empty by default).
    std::vector<TaskBase*> apply_resumability_counters(
        const std::vector<const TaskBase*>& input_tasks, const std::vector<TaskBase*>& output_tasks,
        const std::function<void(const ResumabilityDelta&)>& emit,
        const std::function<bool(const std::string&)>& completed = {}) const;

private:
    const ProcessingStage& stage_;
};

}  // namespace curator

#endif
