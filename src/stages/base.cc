// Ports of ProcessingStage.with_ and CompositeStage._apply_with_ (stages/base.py).

#include "curator/stages/base.h"
#include "curator/stages/config_json.h"

#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <stdexcept>

namespace curator {

Resources resources_from_config(const stage_detail::StageConfig& config) {
    Resources resources(config.number("cpus", 1.0), config.number("gpu_memory_gb", 0.0),
                        config.number("gpus", 0.0));
    resources.is_spmd = config.boolean("is_spmd", false);
    if (resources.is_spmd) {
        const double whole = std::round(resources.gpus);
        if (resources.gpus < 1.0 || std::fabs(resources.gpus - whole) > 1e-6) {
            char text[256];
            std::snprintf(text, sizeof text,
                          "Invalid shape: Resources(cpus=%g, gpus=%g, is_spmd=true). If self.is_spmd is True, "
                          "self.gpus needs to be an integer > 0 (e.g. 1, 2, 3, 3.0).",
                          resources.cpus, resources.gpus);
            throw std::invalid_argument(text);
        }
    }
    return resources;
}

std::shared_ptr<ProcessingStage> ProcessingStage::with_(const std::map<std::string, std::string>& kwargs) {
    for (const auto& entry : kwargs) {
        const std::string& key = entry.first;
        const std::string& value = entry.second;
        if (key == "name") {
            set_name(value);
        } else if (key == "cpus" || key == "gpus" || key == "gpu_memory_gb") {
            char* end = nullptr;
            std::strtod(value.c_str(), &end);
            if (end == value.c_str() || *end != '\0') {
                throw std::invalid_argument("with_() value for '" + key + "' must be a number");
            }
        } else if (key == "batch_size") {
            char* end = nullptr;
            std::strtoll(value.c_str(), &end, 10);
            if (end == value.c_str() || *end != '\0') {
                throw std::invalid_argument("with_() value for 'batch_size' must be an integer");
            }
        } else {
            // Upstream with_(**kwargs) raises TypeError for unexpected keywords.
            throw std::invalid_argument("with_() got an unexpected keyword argument '" + key + "'");
        }
    }
    return nullptr;  // name/resources validation only in this port; subclasses apply overrides
}

DocumentBatch ProcessingStage::process_data(DocumentBatch batch) {
    // Upstream ProcessingStage.process_data is abstract; only planning-only stages (and the
    // test fixtures that mirror them) reach this default.
    (void)batch;
    throw std::logic_error("stage " + name() +
                           " (" + class_name() + ") does not implement process_data");
}

void ProcessingStage::setup_on_node(const std::string& node_id) { (void)node_id; }

void ProcessingStage::setup(const std::string& worker_id) { (void)worker_id; }

std::vector<std::shared_ptr<ProcessingStage>> CompositeStage::decompose_and_apply_with() {
    std::vector<std::shared_ptr<ProcessingStage>> stages = decompose();
    for (const WithOperation& operation : with_operations_) {
        std::map<std::string, std::shared_ptr<ProcessingStage>> by_name;
        for (const auto& stage : stages) {
            by_name[stage->name()] = stage;
        }
        if (by_name.size() != stages.size()) {
            throw std::invalid_argument(
                "All stages must have unique names in composite stage to apply configuration changes using with_().");
        }
        for (const auto& entry : operation) {
            if (by_name.find(entry.first) == by_name.end()) {
                throw std::invalid_argument("Stage " + entry.first +
                                            " not found in composite stage to apply configuration changes "
                                            "using with_().");
            }
        }
        std::vector<std::shared_ptr<ProcessingStage>> applied;
        for (const auto& stage : stages) {
            const auto operation_entry = operation.find(stage->name());
            if (operation_entry != operation.end()) {
                stage->with_(operation_entry->second);
            }
            applied.push_back(stage);
        }
        stages = applied;
    }
    return stages;
}

}  // namespace curator
