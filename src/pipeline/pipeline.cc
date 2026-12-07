// Port of upstream pipeline/pipeline.py (Pipeline planning and the pure helpers).

#include "curator/pipeline/pipeline.h"

#include "curator/tasks/sentinels.h"

#include <cmath>
#include <sstream>
#include <stdexcept>

namespace curator {
namespace {

// Python str(float): integral values keep one decimal, others use the shortest round-trip
// representation (matched by printing with enough precision and trimming).
std::string py_float_str(double value) {
    std::ostringstream out;
    out.precision(15);
    out << value;
    std::string text = out.str();
    if (text.find_first_of(".eE") == std::string::npos) {
        text += ".0";
    }
    return text;
}

}  // namespace

void append_input_requirements(std::vector<std::string>& lines, const StageInputSpecs& input_specs) {
    if (!input_specs.is_map) {
        if (input_specs.single.attrs.empty() && input_specs.single.cols.empty()) {
            return;
        }
        lines.push_back("  Inputs:");
        if (!input_specs.single.attrs.empty()) {
            std::string line = "    Required attributes: ";
            for (std::size_t i = 0; i < input_specs.single.attrs.size(); ++i) {
                if (i) {
                    line += ", ";
                }
                line += input_specs.single.attrs[i];
            }
            lines.push_back(line);
        }
        if (!input_specs.single.cols.empty()) {
            std::string line = "    Required columns: ";
            for (std::size_t i = 0; i < input_specs.single.cols.size(); ++i) {
                if (i) {
                    line += ", ";
                }
                line += input_specs.single.cols[i];
            }
            lines.push_back(line);
        }
        return;
    }

    std::vector<std::pair<std::string, StageInputSpec>> visible;
    for (const auto& entry : input_specs.per_task) {
        if (!entry.second.attrs.empty() || !entry.second.cols.empty()) {
            visible.push_back(entry);
        }
    }
    if (visible.empty()) {
        return;
    }
    lines.push_back("  Inputs:");
    for (const auto& entry : visible) {
        lines.push_back("    " + entry.first + ":");
        if (!entry.second.attrs.empty()) {
            std::string line = "      Required attributes: ";
            for (std::size_t i = 0; i < entry.second.attrs.size(); ++i) {
                if (i) {
                    line += ", ";
                }
                line += entry.second.attrs[i];
            }
            lines.push_back(line);
        }
        if (!entry.second.cols.empty()) {
            std::string line = "      Required columns: ";
            for (std::size_t i = 0; i < entry.second.cols.size(); ++i) {
                if (i) {
                    line += ", ";
                }
                line += entry.second.cols[i];
            }
            lines.push_back(line);
        }
    }
}

void assign_root_task_ids(std::vector<TaskBase*>& initial_tasks) {
    for (std::size_t i = 0; i < initial_tasks.size(); ++i) {
        if (initial_tasks[i]->is_empty_task()) {
            continue;
        }
        initial_tasks[i]->set_task_id("0", std::to_string(i));
    }
}

Pipeline::Pipeline(std::string name, std::string description)
    : name_(std::move(name)), description_(std::move(description)) {}

Pipeline& Pipeline::add_stage(std::shared_ptr<ProcessingStage> stage) {
    if (!stage) {
        throw std::invalid_argument("Stage must be a ProcessingStage, got NoneType");
    }
    stages_.push_back(std::move(stage));
    return *this;
}

void Pipeline::build() {
    if (stages_.empty()) {
        throw std::invalid_argument("Pipeline '" + name_ + "' has no stages");
    }
    const auto decomposed = decompose_stages(stages_);
    stages_ = decomposed.first;
    decomposition_info_ = decomposed.second;
    assign_source_sink_roles();
}

void Pipeline::assign_source_sink_roles() {
    std::vector<std::string> explicit_sources;
    for (const auto& stage : stages_) {
        if (stage->is_source_stage) {
            explicit_sources.push_back(stage->name());
        }
    }
    if (explicit_sources.size() > 1) {
        std::string message = "Pipeline has multiple source stages marked: [";
        for (std::size_t i = 0; i < explicit_sources.size(); ++i) {
            if (i) {
                message += ", ";
            }
            message += "'" + explicit_sources[i] + "'";
        }
        message += "]. At most one is supported.";
        throw std::invalid_argument(message);
    }
    if (explicit_sources.empty()) {
        stages_.front()->is_source_stage = true;
    }

    std::vector<std::string> explicit_sinks;
    for (const auto& stage : stages_) {
        if (stage->is_sink_stage) {
            explicit_sinks.push_back(stage->name());
        }
    }
    if (explicit_sinks.size() > 1) {
        std::string message = "Pipeline has multiple sink stages marked: [";
        for (std::size_t i = 0; i < explicit_sinks.size(); ++i) {
            if (i) {
                message += ", ";
            }
            message += "'" + explicit_sinks[i] + "'";
        }
        message += "]. At most one is supported.";
        throw std::invalid_argument(message);
    }
    if (explicit_sinks.empty()) {
        stages_.back()->is_sink_stage = true;
    }
}

std::pair<std::vector<std::shared_ptr<ProcessingStage>>, std::map<std::string, std::vector<std::string>>>
Pipeline::decompose_stages(const std::vector<std::shared_ptr<ProcessingStage>>& stages) const {
    std::vector<std::shared_ptr<ProcessingStage>> execution_stages;
    std::map<std::string, std::vector<std::string>> decomposition_info;

    for (const auto& stage : stages) {
        // Composite stages decompose; regular stages pass through as [self].
        std::vector<std::shared_ptr<ProcessingStage>> sub_stages;
        const auto* composite = dynamic_cast<const CompositeStage*>(stage.get());
        if (composite != nullptr) {
            sub_stages = const_cast<CompositeStage*>(composite)->decompose_and_apply_with();
        } else {
            sub_stages.push_back(stage);
        }

        if (sub_stages.size() > 1) {
            // Validate that decomposed stages are not themselves composite.
            for (const auto& sub_stage : sub_stages) {
                const auto* nested = dynamic_cast<const CompositeStage*>(sub_stage.get());
                if (nested != nullptr && nested->decompose().size() > 1) {
                    throw std::invalid_argument("Composite stage '" + stage->name() +
                                                "' decomposed into another composite stage '" +
                                                sub_stage->name() + "'. Nested composition is not supported.");
                }
            }
            execution_stages.insert(execution_stages.end(), sub_stages.begin(), sub_stages.end());
            std::vector<std::string>& names = decomposition_info[stage->name()];
            for (const auto& sub_stage : sub_stages) {
                names.push_back(sub_stage->name());
            }
        } else {
            execution_stages.push_back(stage);
        }
    }
    return {execution_stages, decomposition_info};
}

std::string Pipeline::repr() const {
    std::string out = "Pipeline(name='" + name_ + "', stages=[";
    for (std::size_t i = 0; i < stages_.size(); ++i) {
        if (i) {
            out += ", ";
        }
        out += stages_[i]->name() + "(" + stages_[i]->class_name() + ")";
    }
    out += "])";
    return out;
}

std::string Pipeline::describe() const {
    std::vector<std::string> lines;
    lines.push_back("Pipeline: " + name_);
    lines.push_back("Description: " + (description_.empty() ? "No description provided" : description_));
    lines.push_back("Stages: " + std::to_string(stages_.size()));
    lines.push_back("");

    for (std::size_t i = 0; i < stages_.size(); ++i) {
        const auto& stage = stages_[i];
        lines.push_back("Stage " + std::to_string(i + 1) + ": " + stage->name());
        try {
            const StageInputSpecs input_specs = stage->inputs();
            const auto outputs = stage->outputs();
            const Resources resources = stage->resources();

            lines.push_back("  Resources: " + py_float_str(resources.cpus) + " CPUs");
            if (resources.requires_gpu()) {
                lines.push_back("    GPU Memory: " + py_float_str(resources.gpu_memory_gb) + " GB (" +
                                py_float_str(resources.gpus) + " GPUs)");
            }

            lines.push_back(std::string("  Batch size: ") +
                            (stage->has_batch_size() ? std::to_string(stage->batch_size()) : "None"));

            append_input_requirements(lines, input_specs);

            if (!outputs.first.empty() || !outputs.second.empty()) {
                lines.push_back("  Outputs:");
                if (!outputs.first.empty()) {
                    std::string line = "    Output attributes: ";
                    for (std::size_t j = 0; j < outputs.first.size(); ++j) {
                        if (j) {
                            line += ", ";
                        }
                        line += outputs.first[j];
                    }
                    lines.push_back(line);
                }
                if (!outputs.second.empty()) {
                    std::string line = "    Output columns: ";
                    for (std::size_t j = 0; j < outputs.second.size(); ++j) {
                        if (j) {
                            line += ", ";
                        }
                        line += outputs.second[j];
                    }
                    lines.push_back(line);
                }
            }
        } catch (const std::exception& error) {
            lines.push_back(std::string("  Error getting stage info: ") + error.what());
        }
    }
    lines.push_back("");

    std::string out;
    for (std::size_t i = 0; i < lines.size(); ++i) {
        if (i) {
            out.push_back('\n');
        }
        out += lines[i];
    }
    return out;
}

}  // namespace curator
