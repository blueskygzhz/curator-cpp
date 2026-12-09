// Modifier construction shared by the modify CLI command and the Modify stage (modify_spec.h).

#include "curator/stages/text/modifiers/modify_spec.h"

#include <stdexcept>

#include "curator/stages/text/modifiers/c4.h"
#include "curator/stages/text/modifiers/fasttext_label.h"
#include "curator/stages/text/modifiers/string.h"

namespace curator {

std::shared_ptr<DocumentModifier> make_modifier(const ModifySpec& spec) {
    if (spec.label_set && spec.name != "fasttext-label") {
        throw std::invalid_argument("--label requires fasttext-label");
    }
    if (spec.name == "fasttext-label") {
        if (!spec.label_set) {
            throw std::invalid_argument("fasttext-label requires --label");
        }
        if (!spec.patterns.empty()) {
            throw std::invalid_argument("fasttext-label does not accept --pattern");
        }
        return std::make_shared<FastTextLabelModifier>(spec.label);
    }
    if (spec.name == "unicode-reformatter") {
        throw std::invalid_argument(
            "unicode-reformatter requires the upstream ftfy dependency and is not available in the C++ port");
    }
    if (spec.name == "slicer") {
        if (!spec.patterns.empty()) {
            throw std::invalid_argument("slicer does not accept --pattern");
        }
        if (spec.left_index && spec.left_text) {
            throw std::invalid_argument("slicer accepts only one of --left-index and --left-text");
        }
        if (spec.right_index && spec.right_text) {
            throw std::invalid_argument("slicer accepts only one of --right-index and --right-text");
        }
        SlicerBound left;
        if (spec.left_index) {
            left = SlicerBound(SlicerBound::Kind::Index, spec.left_value, "");
        } else if (spec.left_text) {
            left = SlicerBound(SlicerBound::Kind::Text, 0, spec.left_string);
        }
        SlicerBound right;
        if (spec.right_index) {
            right = SlicerBound(SlicerBound::Kind::Index, spec.right_value, "");
        } else if (spec.right_text) {
            right = SlicerBound(SlicerBound::Kind::Text, 0, spec.right_string);
        }
        return std::make_shared<Slicer>(left, right, spec.include_left, spec.include_right, spec.strip);
    }
    if (spec.slicer_option) {
        throw std::invalid_argument(spec.name + " does not accept slicer options");
    }
    if (spec.name == "line-remover") {
        return std::make_shared<LineRemover>(spec.patterns);
    }
    if (!spec.patterns.empty()) {
        throw std::invalid_argument(spec.name + " does not accept --pattern");
    }
    if (spec.name == "quotation-remover") {
        return std::make_shared<QuotationRemover>();
    }
    if (spec.name == "url-remover") {
        return std::make_shared<UrlRemover>();
    }
    if (spec.name == "markdown-remover") {
        return std::make_shared<MarkdownRemover>();
    }
    if (spec.name == "newline-normalizer") {
        return std::make_shared<NewlineNormalizerModifier>();
    }
    if (spec.name == "boilerplate-string") {
        return std::make_shared<BoilerPlateStringModifier>();
    }
    if (spec.name != "slicer") {
        throw std::invalid_argument("unknown modifier: " + spec.name);
    }
    throw std::logic_error("unreachable modifier branch");
}

}  // namespace curator
