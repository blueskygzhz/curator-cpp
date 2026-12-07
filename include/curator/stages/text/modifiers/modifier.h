#ifndef CURATOR_STAGES_TEXT_MODIFIERS_MODIFIER_H
#define CURATOR_STAGES_TEXT_MODIFIERS_MODIFIER_H

#include <string>
#include <vector>

namespace curator {

// Ports of the pure normalization/validation helpers of upstream
// nemo_curator/stages/text/modifiers/modifier.py (the Modify stage's field bookkeeping).
// Modifiers are reduced to name descriptors: the callable/modifier bodies themselves are
// runtime-specific. Error messages match upstream ValueError/TypeError text.

struct ModifierDesc {
    std::string name;  // DocumentModifier.name or callable.__name__
};

// "name" for a single modifier, else "modifier_chain_of_" + names joined with "_".
std::string get_modifier_stage_name(const std::vector<ModifierDesc>& modifiers);

// _normalize_input_fields: str -> [[s] per modifier]; list[str] of len 1 or len(modifiers);
// list[list[str]] of len 1 or len(modifiers). Throws std::invalid_argument with the upstream
// messages. `kind` reports which form the input had (0 = str, 1 = list[str], 2 = list[list[str]]).
std::vector<std::vector<std::string>> normalize_input_fields(
    int input_kind, const std::vector<std::vector<std::string>>& input_fields,
    const std::vector<ModifierDesc>& modifiers);

// _normalize_output_fields: output_kind 0 = None, 1 = str, 2 = list (entries may be absent
// strings for None). Entries use `present[i]` == false for None.
std::vector<std::string> normalize_output_fields(
    int output_kind, const std::vector<std::string>& output_fields,
    const std::vector<bool>& present, const std::vector<std::vector<std::string>>& input_fields,
    const std::vector<ModifierDesc>& modifiers);

// Modify.__post_init__ validation of input_fields == None: upstream raises
// "Input field cannot be None"; an empty modifier list raises
// "modifier_fn list cannot be empty" (checked before normalization).
void validate_modifiers_not_empty(const std::vector<ModifierDesc>& modifiers);

}  // namespace curator

#endif
