#ifndef CURATOR_STAGES_SYNTHETIC_NEMOTRON_CC_PROMPTS_H
#define CURATOR_STAGES_SYNTHETIC_NEMOTRON_CC_PROMPTS_H

#include <string>

namespace curator {

// Port of nemo_curator/stages/synthetic/nemotron_cc/prompts.py: the Nemotron-CC
// system prompts and prompt templates (the "{document}" placeholders are kept
// verbatim; upstream callers fill them with str.format-style substitution).

const std::string& nemotron_cc_system_prompt();
const std::string& nemotron_cc_distill_system_prompt();
const std::string& wikipedia_rephrasing_prompt_template();
const std::string& diverse_qa_prompt_template();
const std::string& distill_prompt_template();
const std::string& extract_knowledge_prompt_template();
const std::string& knowledge_list_prompt_template();

}  // namespace curator

#endif  // CURATOR_STAGES_SYNTHETIC_NEMOTRON_CC_PROMPTS_H
