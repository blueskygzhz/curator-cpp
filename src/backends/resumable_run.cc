#include "curator/backends/resumable_run.h"

#include "curator/utils/checkpoint.h"

#include <stdexcept>

namespace curator {

void validate_resumable(const std::vector<StagePlan>& plans) {
    std::vector<std::string> non_resumable;
    for (const StagePlan& plan : plans) {
        if (!plan.is_resumable || plan.barrier) {
            non_resumable.push_back(plan.name);
        }
    }
    if (!non_resumable.empty()) {
        std::string message = "checkpoint_path was set, but these stages are not marked resumable: [";
        for (std::size_t i = 0; i < non_resumable.size(); ++i) {
            if (i) {
                message += ", ";
            }
            message += "'" + non_resumable[i] + "'";
        }
        message += "]. Set is_resumable=True on a stage only once you've confirmed its input\u2192output mapping is "
                   "resumability-safe.";
        throw std::invalid_argument(message);
    }
}

ResumableRunResult run_resumable_pipeline(const std::vector<StagePlan>& plans, const std::string& checkpoint_path,
                                          const std::string& writer_id, const std::vector<std::string>& source_ids,
                                          const ExecuteKept& execute, const WriteSourceOutput& write_output) {
    validate_resumable(plans);
    if (source_ids.empty()) {
        throw std::invalid_argument("no source ids");
    }
    ResumabilityState state(checkpoint_path, writer_id);
    const std::vector<bool> flags = state.are_completed(source_ids);
    ResumableRunResult result;
    std::vector<std::size_t> kept;
    for (std::size_t i = 0; i < source_ids.size(); ++i) {
        if (flags[i]) {
            result.skipped_indices.push_back(i);
        } else {
            result.ran_indices.push_back(i);
            kept.push_back(i);
        }
    }
    if (kept.empty()) {
        throw std::invalid_argument("No tasks to process, can't continue");
    }

    std::vector<ResumabilityDelta> emitted;
    for (const std::size_t index : kept) {
        emitted.push_back(ResumabilityDelta{"0_" + source_ids[index], source_ids[index], +1});
    }
    state.apply_deltas(emitted);

    std::vector<bool> finished(source_ids.size(), false);
    const SourceDone done = [&](std::size_t source_index, const std::vector<std::string>& outputs, bool ok) {
        if (source_index >= source_ids.size() || finished[source_index]) {
            throw std::logic_error("source reported twice or out of range: " + std::to_string(source_index));
        }
        if (!ok) {
            return;  // stays pending
        }
        write_output(source_index, outputs);
        const std::string& sid = source_ids[source_index];
        state.apply_deltas({ResumabilityDelta{"0_" + sid + "_0", sid, -1}});
        finished[source_index] = true;
    };
    execute(kept, done);
    state.close();

    for (const std::size_t index : kept) {
        if (!finished[index]) {
            result.failed_indices.push_back(index);
        }
    }
    return result;
}

}  // namespace curator
