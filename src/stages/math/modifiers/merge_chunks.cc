#include "curator/stages/math/modifiers/merge_chunks.h"

#include <algorithm>
#include <map>
#include <set>

#include "curator/python_semantics.h"
#include "curator/stages/detail/fragments.h"

namespace curator {
namespace {

std::string fragment_or_null(const DocumentBatch::Record& record, const std::string& key) {
    const auto it = record.find(key);
    return it == record.end() ? "null" : it->second;
}

bool contains(const std::vector<std::string>& values, const std::string& key) {
    return std::find(values.begin(), values.end(), key) != values.end();
}

// Python len() of the merged text: code point count.
std::size_t py_len(const std::string& text) {
    std::size_t count = 0;
    for (std::size_t i = 0; i < text.size();) {
        next_utf8_code_point(text, i);
        ++count;
    }
    return count;
}

}  // namespace

DocumentBatch ChunkMergeStage::process(const DocumentBatch& batch,
                                       const std::vector<std::string>& columns) const {
    DocumentBatch result;
    result.columns = columns;
    if (batch.records.empty()) {
        return result;
    }
    const std::vector<std::string> groupby =
        groupby_columns.empty() ? std::vector<std::string>{"url"} : groupby_columns;
    const std::vector<std::string> markers =
        no_content_markers.empty()
            ? std::vector<std::string>{"NO USEFUL CONTENT", "\"NO USEFUL CONTENT\""}
            : no_content_markers;
    const std::vector<std::string> sums =
        sum_columns.empty() ? std::vector<std::string>{"num_generated_tokens", "num_input_tokens"}
                            : sum_columns;

    // Dedup by (groupby, chunk_id) keeping the first occurrence (pandas drop_duplicates).
    const std::vector<std::string> dedup_cols = [&] {
        std::vector<std::string> cols = groupby;
        cols.push_back(chunk_id_field);
        return cols;
    }();
    std::set<std::vector<std::string>> seen;
    std::vector<const DocumentBatch::Record*> rows;
    for (const auto& record : batch.records) {
        std::vector<std::string> key;
        for (const auto& col : dedup_cols) {
            key.push_back(fragment_or_null(record, col));
        }
        if (seen.insert(key).second) {
            rows.push_back(&record);
        }
    }

    // Drop null/empty/newline-only/marker text (isin + notna upstream).
    std::vector<const DocumentBatch::Record*> filtered;
    for (const auto* record : rows) {
        const std::string text = fragment_or_null(*record, text_field);
        if (detail::fragment_is_null(text)) {
            continue;
        }
        if (detail::fragment_is_string(text)) {
            const std::string decoded = decode_json_string(text);
            if (decoded.empty() || decoded == "\n" ||
                std::find(markers.begin(), markers.end(), decoded) != markers.end()) {
                continue;
            }
        }
        filtered.push_back(record);
    }
    if (filtered.empty()) {
        return result;
    }

    const bool concat_raw = has_raw_text_field && contains(columns, raw_text_field);

    // pandas dtype inference for the concat columns: a column whose non-null values
    // are all numeric is a numeric dtype, so nulls become NaN and .astype(str)
    // renders them "nan"; otherwise the column is object dtype and nulls render
    // "None" (bool/mixed columns with nulls stay object upstream).
    const auto is_concat_column = [&](const std::string& col) {
        return col == text_field || (concat_raw && col == raw_text_field);
    };
    // pandas infers the column dtype at aggregation time, i.e. after the marker/
    // null filters above have removed rows.
    std::map<std::string, bool> numeric_typed;
    for (const auto& col : columns) {
        if (!is_concat_column(col)) {
            continue;
        }
        bool any_value = false;
        bool all_numeric = true;
        for (const auto* record : filtered) {
            const std::string value = fragment_or_null(*record, col);
            if (detail::fragment_is_null(value)) {
                continue;
            }
            any_value = true;
            if (!detail::fragment_is_number(value)) {
                all_numeric = false;
            }
        }
        numeric_typed[col] = any_value && all_numeric;
    }
    const auto concat_value = [&](const DocumentBatch::Record& record,
                                  const std::string& col) {
        const std::string value = fragment_or_null(record, col);
        if (detail::fragment_is_null(value)) {
            return numeric_typed[col] ? std::string("nan") : std::string("None");
        }
        return detail::fragment_to_py_str(value);
    };

    // pandas sort_values raises on mixed-type keys (numbers among strings etc.).
    {
        std::vector<std::string> keys;
        for (const auto* record : filtered) {
            for (const auto& col : dedup_cols) {
                keys.push_back(fragment_or_null(*record, col));
            }
        }
        detail::fragment_sort_check(keys);
    }

    // Sort by (groupby, chunk_id); keys are unique post-dedup, so stability is moot.
    std::sort(filtered.begin(), filtered.end(), [&](const DocumentBatch::Record* a,
                                                    const DocumentBatch::Record* b) {
        for (const auto& col : dedup_cols) {
            const std::string lhs = fragment_or_null(*a, col);
            const std::string rhs = fragment_or_null(*b, col);
            if (lhs != rhs) {
                return detail::fragment_less(lhs, rhs);
            }
        }
        return false;
    });

    // pandas groupby uses dropna=True: rows with a null in any groupby column are
    // dropped before grouping.
    {
        std::vector<const DocumentBatch::Record*> kept;
        for (const auto* record : filtered) {
            bool null_key = false;
            for (const auto& col : groupby) {
                if (detail::fragment_is_null(fragment_or_null(*record, col))) {
                    null_key = true;
                    break;
                }
            }
            if (!null_key) {
                kept.push_back(record);
            }
        }
        filtered = std::move(kept);
    }

    // Groups in order of first appearance (groupby sort=False).
    std::vector<std::vector<const DocumentBatch::Record*>> groups;
    std::vector<std::vector<std::string>> group_keys;
    for (const auto* record : filtered) {
        std::vector<std::string> key;
        for (const auto& col : groupby) {
            key.push_back(fragment_or_null(*record, col));
        }
        if (groups.empty() || group_keys.back() != key) {
            groups.emplace_back();
            group_keys.push_back(key);
        }
        groups.back().push_back(record);
    }

    for (std::size_t g = 0; g < groups.size(); ++g) {
        const auto& group = groups[g];
        DocumentBatch::Record merged;
        std::string merged_text;
        for (const auto& col : columns) {
            if (contains(groupby, col)) {
                merged[col] = fragment_or_null(*group.front(), col);
                continue;
            }
            if (col == text_field || (concat_raw && col == raw_text_field)) {
                std::string joined;
                for (std::size_t i = 0; i < group.size(); ++i) {
                    if (i) {
                        joined += separator;
                    }
                    joined += concat_value(*group[i], col);
                }
                if (col == text_field) {
                    merged_text = joined;
                }
                merged[col] = detail::py_json_quote(joined);
                continue;
            }
            if (contains(sums, col)) {
                bool any_null = false;
                bool any_float = false;
                long long int_sum = 0;
                double float_sum = 0.0;
                for (const auto* record : group) {
                    const std::string value = fragment_or_null(*record, col);
                    if (detail::fragment_is_null(value)) {
                        any_null = true;
                        continue;
                    }
                    if (detail::fragment_is_int(value)) {
                        int_sum += detail::fragment_to_int(value);
                        float_sum += static_cast<double>(detail::fragment_to_int(value));
                    } else if (detail::fragment_is_number(value)) {
                        any_float = true;
                        float_sum += detail::fragment_to_double(value);
                    }
                }
                if (any_null || any_float) {
                    merged[col] = py_float_repr(float_sum);
                } else {
                    merged[col] = std::to_string(int_sum);
                }
                continue;
            }
            // "first": first non-null value.
            merged[col] = "null";
            for (const auto* record : group) {
                const std::string value = fragment_or_null(*record, col);
                if (!detail::fragment_is_null(value)) {
                    merged[col] = value;
                    break;
                }
            }
        }
        // Post-filter: text not empty/newline-only and len <= max_text_length.
        if (merged_text.empty() || merged_text == "\n" ||
            static_cast<long long>(py_len(merged_text)) > max_text_length) {
            continue;
        }
        result.records.push_back(std::move(merged));
    }
    return result;
}

}  // namespace curator
