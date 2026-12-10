// Stage registry (include/curator/stages/registry.h).

#include "curator/stages/registry.h"

#include "curator/stages/builtin_stages.h"
#include "curator/stages/text/modules_stages.h"

#include <algorithm>
#include <map>
#include <stdexcept>

namespace curator {
namespace {

std::map<std::string, StageFactory>& factories() {
    static std::map<std::string, StageFactory> registry;
    return registry;
}

void ensure_builtins_registered() {
    static const bool registered = []() {
        register_stage("ScoreFilter", [](const std::string& config) -> std::shared_ptr<ProcessingStage> {
            return std::make_shared<ScoreFilterStage>(config);
        });
        register_stage("TextLengthFilter", [](const std::string& config) -> std::shared_ptr<ProcessingStage> {
            return std::make_shared<TextLengthFilterStage>(config);
        });
        register_stage("ExactDuplicates", [](const std::string& config) -> std::shared_ptr<ProcessingStage> {
            return std::make_shared<ExactDedupStage>(config);
        });
        register_stage("DocumentSplitter", [](const std::string& config) -> std::shared_ptr<ProcessingStage> {
            return std::make_shared<DocumentSplitterStage>(config);
        });
        register_stage("DocumentJoiner", [](const std::string& config) -> std::shared_ptr<ProcessingStage> {
            return std::make_shared<DocumentJoinerStage>(config);
        });
        register_stage("Modify", [](const std::string& config) -> std::shared_ptr<ProcessingStage> {
            return std::make_shared<ModifyStage>(config);
        });
        register_stage("AddId", [](const std::string& config) -> std::shared_ptr<ProcessingStage> {
            return std::make_shared<AddIdStage>(config);
        });
        register_stage("JsonlReader", [](const std::string& config) -> std::shared_ptr<ProcessingStage> {
            return std::make_shared<JsonlReaderStage>(config);
        });
        register_stage("Filter", [](const std::string& config) -> std::shared_ptr<ProcessingStage> {
            return std::make_shared<FilterStage>(config);
        });
        return true;
    }();
    (void)registered;
}

}  // namespace

void register_stage(const std::string& class_name, StageFactory factory) {
    if (class_name.empty()) {
        throw std::invalid_argument("stage class name must not be empty");
    }
    if (!factory) {
        throw std::invalid_argument("stage factory must not be empty");
    }
    factories()[class_name] = std::move(factory);
}

void register_builtin_stages() { ensure_builtins_registered(); }

std::shared_ptr<ProcessingStage> build_stage(const std::string& class_name,
                                            const std::string& config_json) {
    ensure_builtins_registered();
    const auto it = factories().find(class_name);
    if (it == factories().end()) {
        std::string known;
        for (const std::string& name : registered_stage_names()) {
            if (!known.empty()) {
                known += ", ";
            }
            known += name;
        }
        throw std::invalid_argument("unknown stage class '" + class_name + "' (registered: " + known + ")");
    }
    std::shared_ptr<ProcessingStage> stage = it->second(config_json);
    if (!stage) {
        throw std::runtime_error("stage factory for '" + class_name + "' returned null");
    }
    return stage;
}

std::vector<std::string> registered_stage_names() {
    ensure_builtins_registered();
    std::vector<std::string> names;
    names.reserve(factories().size());
    for (const auto& entry : factories()) {
        names.push_back(entry.first);
    }
    std::sort(names.begin(), names.end());
    return names;
}

}  // namespace curator
