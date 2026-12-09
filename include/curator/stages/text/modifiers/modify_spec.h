#ifndef CURATOR_STAGES_TEXT_MODIFIERS_MODIFY_SPEC_H
#define CURATOR_STAGES_TEXT_MODIFIERS_MODIFY_SPEC_H

#include <memory>
#include <string>
#include <vector>

#include "curator/stages/text/modifiers/doc_modifier.h"

namespace curator {

// One modifier of the modify command: the parsed form of one `--modifier NAME [options]` group of the
// CLI, shared with the Modify stage so both build modifiers through make_modifier.
struct ModifySpec {
    std::string name;
    std::vector<std::string> patterns;
    bool left_index = false, left_text = false, right_index = false, right_text = false;
    long long left_value = 0, right_value = 0;
    std::string left_string, right_string;
    std::string label;
    bool include_left = true, include_right = true, strip = true;
    bool slicer_option = false;
    bool label_set = false;
};

// Builds the modifier a ModifySpec describes. Throws std::invalid_argument with the CLI's message when
// the options do not fit the modifier.
std::shared_ptr<DocumentModifier> make_modifier(const ModifySpec& spec);

}  // namespace curator

#endif
