#include "curator/backends/local.h"

#include "curator/stages/text/io/jsonl.h"

#include <ostream>
#include <stdexcept>
#include <utility>

namespace curator {

TextLengthFilter::TextLengthFilter(std::size_t minimum, std::size_t maximum)
    : minimum_(minimum), maximum_(maximum) {
    if (minimum > maximum) {
        throw std::invalid_argument("minimum text length exceeds maximum text length");
    }
}

std::unique_ptr<Stage> TextLengthFilter::new_run() const {
    return std::unique_ptr<Stage>(new TextLengthFilter(minimum_, maximum_));
}

bool TextLengthFilter::keep(const Document& document) {
    return document.text_length >= minimum_ && document.text_length <= maximum_;
}

std::unique_ptr<Stage> ExactDeduplication::new_run() const {
    return std::unique_ptr<Stage>(new ExactDeduplication());
}

bool ExactDeduplication::keep(const Document& document) {
    return seen_.insert(document.text).second;
}

LocalPipeline& LocalPipeline::add_stage(std::unique_ptr<Stage> stage) {
    if (!stage) {
        throw std::invalid_argument("cannot add a null stage");
    }
    stages_.push_back(std::move(stage));
    return *this;
}

RunStats LocalPipeline::run(std::istream& input, std::ostream& output,
                       const std::string& text_field) const {
    if (text_field.empty()) {
        throw std::invalid_argument("text field must not be empty");
    }

    std::vector<std::unique_ptr<Stage>> stages;
    stages.reserve(stages_.size());
    for (const auto& stage : stages_) {
        auto instance = stage->new_run();
        if (!instance) {
            throw std::logic_error("stage returned a null run instance");
        }
        stages.push_back(std::move(instance));
    }

    JsonlReader reader(input, text_field);
    RunStats stats = {0, 0};
    Document document;
    while (reader.read(document)) {
        ++stats.read;
        bool keep = true;
        for (auto& stage : stages) {
            if (!stage->keep(document)) {
                keep = false;
                break;
            }
        }
        if (keep) {
            output << document.json << '\n';
            if (!output) {
                throw std::runtime_error("failed to write JSONL output");
            }
            ++stats.written;
        }
    }
    return stats;
}

}  // namespace curator
