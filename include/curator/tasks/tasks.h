#ifndef CURATOR_TASKS_TASKS_H
#define CURATOR_TASKS_TASKS_H

#include <string>
#include <utility>

namespace curator {

// Port of the Task surface used by the executor backends (tasks/tasks.py). The framework
// assigns task_id via set_task_id(parent, suffix) at every stage boundary; it is an
// underscore-joined id path ("abc123_0_5" = source abc123, child 0, grandchild 5).
class TaskBase {
public:
    virtual ~TaskBase() = default;

    const std::string& task_id() const { return task_id_; }
    // task.task_id = id (plain assignment, used for the random "r"-prefixed fallback).
    void set_task_id_str(std::string task_id) { task_id_ = std::move(task_id); }
    // Task._set_task_id: parent id and this task's segment joined by "_"; an empty parent is
    // dropped so it contributes no leading "_".
    void set_task_id(const std::string& parent_task_id, const std::string& suffix) {
        task_id_ = parent_task_id.empty() ? suffix : parent_task_id + "_" + suffix;
    }
    // Content-based id for source tasks ("" when the subclass has none).
    virtual std::string get_deterministic_id() const { return ""; }
    // Task.get_source_id: trailing segment of the task id path.
    std::string get_source_id() const {
        const auto underscore = task_id_.find_last_of('_');
        return underscore == std::string::npos ? task_id_ : task_id_.substr(underscore + 1);
    }

    const std::string& source_id() const { return source_id_; }  // _source_id
    void set_source_id(std::string source_id) { source_id_ = std::move(source_id); }

    // _is_sentinel: a payload-less NoneTask/FailedTask marker.
    virtual bool is_sentinel() const { return false; }
    virtual bool is_none_task() const { return false; }
    virtual bool is_failed_task() const { return false; }
    virtual bool is_empty_task() const { return false; }

private:
    std::string task_id_;
    std::string source_id_;
};

}  // namespace curator

#endif
