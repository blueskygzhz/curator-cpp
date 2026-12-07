#ifndef CURATOR_UTILS_PROMPTS_H
#define CURATOR_UTILS_PROMPTS_H

#include <string>

namespace curator {

// Port of nemo_curator/utils/prompts.py: prompt template constants (the
// {text}/{provisioning_path}/... placeholders are kept verbatim).

const std::string& html_to_text_prompt();
const std::string& html_to_text_prompt_code();
const std::string& math_topic_classification_prompt();
const std::string& code_quality_prompt_simplified();
const std::string& code_quality_prompt();
const std::string& mind_two_profs();
const std::string& mind_teacher_student();
const std::string& mind_two_students();
const std::string& mind_interview();
const std::string& mind_problem_solving();
const std::string& mind_layman_knowall();
const std::string& mind_debate();

}  // namespace curator

#endif  // CURATOR_UTILS_PROMPTS_H
