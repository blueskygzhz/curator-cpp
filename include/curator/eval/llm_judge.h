#ifndef CURATOR_LLM_JUDGE_H
#define CURATOR_LLM_JUDGE_H

#include <string>

namespace curator {

// eval/llm_judge/workflow.py FilterOperator.
enum class FilterOperator { Eq, Ne, Gt, Gte, Lt, Lte, In, NotIn };

// Parses the upstream operator spelling; unknown names throw std::invalid_argument like the
// upstream ValueError("Unsupported filter operator ...").
FilterOperator parse_filter_operator(const std::string& name);

// _keep_judge_score: whether judge_result[score_name]["score"] satisfies `actual <op> expected`.
// judge_result_json and expected_json are arbitrary JSON documents (fragments). Missing keys,
// non-container judge results and Python TypeError cases (ordering mixed types, membership in
// a non-container) all yield false, mirroring the upstream try/except semantics.
bool keep_judge_score(const std::string& judge_result_json, const std::string& score_name,
                      FilterOperator op, const std::string& expected_json);

}  // namespace curator

#endif
