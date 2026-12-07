#ifndef CURATOR_PIPELINE_PIPELINE_H
#define CURATOR_PIPELINE_PIPELINE_H

#include <map>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "curator/stages/base.h"
#include "curator/tasks/tasks.h"

namespace curator {

// Port of pipeline/pipeline.py: Pipeline planning (add_stage/build/decompose/describe) plus the
// pure helpers _append_input_requirements and assign_root_task_ids. The executor-bound run()
// path (Ray/Xenna resumability, manifests) is not portable; backends/local.h provides the
// port-local sequential executor.

// _append_input_requirements: appends the "  Inputs:" block to describe() lines.
void append_input_requirements(std::vector<std::string>& lines, const StageInputSpecs& input_specs);

// assign_root_task_ids: initial tasks are direct children of the implicit root "0"
// ("0_0", "0_1", ...); EmptyTask instances are skipped (already "0").
void assign_root_task_ids(std::vector<TaskBase*>& initial_tasks);

class Pipeline {
public:
    explicit Pipeline(std::string name, std::string description = "");

    Pipeline& add_stage(std::shared_ptr<ProcessingStage> stage);
    const std::string& name() const { return name_; }
    const std::string& description() const { return description_; }
    const std::vector<std::shared_ptr<ProcessingStage>>& stages() const { return stages_; }
    const std::map<std::string, std::vector<std::string>>& decomposition_info() const {
        return decomposition_info_;
    }

    // build(): "Pipeline '<name>' has no stages" when empty; decomposes composite stages and
    // assigns the source/sink roles (at most one each; first/last stages by default).
    void build();

    // __repr__: Pipeline(name='x', stages=[name(Class), ...]).
    std::string repr() const;
    // describe(): the multi-line human-readable plan.
    std::string describe() const;

private:
    void assign_source_sink_roles();
    std::pair<std::vector<std::shared_ptr<ProcessingStage>>, std::map<std::string, std::vector<std::string>>>
    decompose_stages(const std::vector<std::shared_ptr<ProcessingStage>>& stages) const;

    std::string name_;
    std::string description_;
    std::vector<std::shared_ptr<ProcessingStage>> stages_;
    std::map<std::string, std::vector<std::string>> decomposition_info_;
};

}  // namespace curator

#endif
