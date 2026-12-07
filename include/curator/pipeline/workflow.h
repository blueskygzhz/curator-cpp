#ifndef CURATOR_PIPELINE_WORKFLOW_H
#define CURATOR_PIPELINE_WORKFLOW_H

#include <map>
#include <string>
#include <utility>

namespace curator {

// Port of pipeline/workflow.py.

// WorkflowRunResult: pipeline task payloads are reduced to per-pipeline counts in this port;
// metadata carries portable string values.
struct WorkflowRunResult {
    std::string workflow_name;
    std::map<std::string, std::size_t> pipeline_tasks;

    void add_pipeline_tasks(const std::string& pipeline_name, std::size_t tasks) {
        pipeline_tasks[pipeline_name] = tasks;
    }
    void extend_metadata(const std::map<std::string, std::string>& updates) {
        for (std::map<std::string, std::string>::const_iterator it = updates.begin();
             it != updates.end(); ++it) {
            metadata[it->first] = it->second;
        }
    }
    void add_metadata(const std::string& key, const std::string& value) { metadata[key] = value; }
    std::string get_metadata(const std::string& key) const {
        const auto it = metadata.find(key);
        return it == metadata.end() ? "" : it->second;
    }

    std::map<std::string, std::string> metadata;
};

// WorkflowBase: high-level workflow interface; run() is executor-bound in upstream and stays
// abstract here.
class WorkflowBase {
public:
    explicit WorkflowBase(std::string name) : name_(std::move(name)) {}
    virtual ~WorkflowBase() = default;
    const std::string& name() const { return name_; }
    virtual WorkflowRunResult run() const = 0;

private:
    std::string name_;
};

}  // namespace curator

#endif
