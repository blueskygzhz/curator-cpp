// Port of BaseStageAdapter from upstream backends/base.py (_post_process_task_ids and the
// opt-in resumability counters).

#include "curator/backends/base.h"

#include <algorithm>
#include <random>
#include <stdexcept>

namespace curator {
namespace {

std::string random_task_id() {
    static const char* digits = "0123456789abcdef";
    std::random_device device;
    std::string id = "r";
    for (int i = 0; i < 32; ++i) {
        id.push_back(digits[device() & 0xf]);
    }
    return id;
}

}  // namespace

void BaseStageAdapter::post_process_task_ids(const std::vector<const TaskBase*>& input_tasks,
                                             const std::vector<TaskBase*>& output_tasks) const {
    const bool is_source = stage_.is_source_stage;

    if (input_tasks.size() == 1) {
        // Fan-out (including a source reading from EmptyTask): every output is a child of the
        // single input.
        const std::string& parent_id = input_tasks.front()->task_id();
        for (std::size_t i = 0; i < output_tasks.size(); ++i) {
            const std::string deterministic = is_source ? output_tasks[i]->get_deterministic_id() : "";
            output_tasks[i]->set_task_id(parent_id, deterministic.empty() ? std::to_string(i) : deterministic);
        }
        return;
    }

    if (output_tasks.size() == input_tasks.size()) {
        // Positional 1:1. A NoneTask sentinel remains aligned with the parent whose output was
        // filtered.
        for (std::size_t i = 0; i < input_tasks.size(); ++i) {
            const std::string deterministic = is_source ? output_tasks[i]->get_deterministic_id() : "";
            output_tasks[i]->set_task_id(input_tasks[i]->task_id(), deterministic.empty() ? "0" : deterministic);
        }
        return;
    }

    // Ambiguous cardinality: random "r"-prefixed uuid, ancestry not tracked.
    for (TaskBase* task : output_tasks) {
        task->set_task_id_str(random_task_id());
    }
}

std::vector<TaskBase*> BaseStageAdapter::apply_resumability_counters(
    const std::vector<const TaskBase*>& input_tasks, const std::vector<TaskBase*>& output_tasks,
    const std::function<void(const ResumabilityDelta&)>& emit,
    const std::function<bool(const std::string&)>& completed) const {
    if (stage_.is_source_stage) {
        // _source_counters: each real output is a source partition keyed by get_source_id();
        // already-completed sources are dropped and survivors fire +1.
        std::vector<TaskBase*> sources;
        for (TaskBase* task : output_tasks) {
            if (!task->is_sentinel()) {
                sources.push_back(task);
            }
        }
        for (TaskBase* task : sources) {
            task->set_source_id(task->get_source_id());
        }
        std::vector<ResumabilityDelta> deltas;
        std::vector<TaskBase*> survivors;
        for (TaskBase* task : sources) {
            if (completed && completed(task->source_id())) {
                continue;
            }
            deltas.emplace_back(task->task_id(), task->source_id(), 1);
            survivors.push_back(task);
        }
        for (const auto& delta : deltas) {
            emit(delta);
        }
        return survivors;
    }

    if (output_tasks.empty()) {
        return output_tasks;
    }

    const auto has_source = [](const TaskBase* task) { return !task->source_id().empty(); };
    if (!std::any_of(input_tasks.begin(), input_tasks.end(), has_source)) {
        // Pre-source: inputs have no _source_id yet; nothing to track.
        return output_tasks;
    }

    const bool is_sink = stage_.is_sink_stage;
    std::vector<ResumabilityDelta> deltas;

    if (input_tasks.size() == 1 && output_tasks.size() > 1) {
        // Fan-out (1->N): parent consumed (-1); each real child continues (+1, or 0 at a
        // sink); each FailedTask keeps the source open (+1); NoneTask contributes 0. Keyed on
        // output[0].task_id.
        const TaskBase* parent = input_tasks.front();
        std::size_t real = 0, failed = 0;
        for (const TaskBase* task : output_tasks) {
            real += !task->is_sentinel();
            failed += task->is_failed_task();
        }
        const int continuing = is_sink ? 0 : static_cast<int>(real);
        const int delta = continuing + static_cast<int>(failed) - 1;
        deltas.emplace_back(output_tasks.front()->task_id(), parent->source_id(), delta);
        for (TaskBase* task : output_tasks) {
            if (!task->is_sentinel() && task->source_id().empty()) {
                task->set_source_id(parent->source_id());
            }
        }
    } else if (output_tasks.size() == input_tasks.size()) {
        // Positional 1:1; each delta keys on the output id.
        for (std::size_t i = 0; i < input_tasks.size(); ++i) {
            const TaskBase* parent = input_tasks[i];
            TaskBase* result = output_tasks[i];
            const std::string& sid = parent->source_id();
            if (result->is_none_task()) {
                deltas.emplace_back(result->task_id(), sid, -1);
                continue;
            }
            if (result->is_failed_task()) {
                deltas.emplace_back(result->task_id(), sid, 0);
                continue;
            }
            deltas.emplace_back(result->task_id(), sid, is_sink ? -1 : 0);
            if (result->source_id().empty()) {
                result->set_source_id(sid);
            }
        }
    } else {
        // M->K (M!=K): can't attribute parents; skip the counter update for this batch.
        return output_tasks;
    }

    for (const auto& delta : deltas) {
        emit(delta);
    }
    return output_tasks;
}

}  // namespace curator
