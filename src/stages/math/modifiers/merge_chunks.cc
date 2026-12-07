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

// pandas treats numerically equal keys (5 and 5.0) as identical in drop_duplicates
// and groupby; canonicalize number fragments to their double value for key equality.
std::string key_token(const std::string& fragment) {
    if (detail::fragment_is_number(fragment)) {
        double value = detail::fragment_to_double(fragment);
        if (value == 0.0) {
            value = 0.0;  // -0.0 == 0.0 for key equality
        }
        std::string token = "n#";
        token.append(reinterpret_cast<const char*>(&value), sizeof value);
        return token;
    }
    return fragment;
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

    // pandas raises KeyError on the first missing column the stage touches
    // (str(KeyError) is the repr of the field name).
    const auto require_column = [&](const std::string& field) {
        if (std::find(columns.begin(), columns.end(), field) == columns.end()) {
            throw std::runtime_error("'" + field + "'");
        }
    };
    require_column(text_field);
    for (const auto& col : groupby) {
        require_column(col);
    }
    require_column(chunk_id_field);
    // raw_text_field is optional in process(): upstream only concatenates it when
    // the column is present.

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
            key.push_back(key_token(fragment_or_null(record, col)));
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

    // pandas dtypes the whole batch at to_pandas() time, before any row filtering:
    // a column whose non-null values are all ints is int64 (any null or float value
    // promotes it to float64), all-bools is bool (a null demotes to object), and
    // everything else is object. Every aggregation below follows the column dtype.
    enum ColumnDtype { kObject, kInt, kFloat, kBool };
    std::map<std::string, ColumnDtype> column_dtype;
    for (const auto& col : columns) {
        bool any_value = false;
        bool any_null = false;
        bool all_int = true;
        bool all_number = true;
        bool all_bool = true;
        for (const auto& record : batch.records) {
            const std::string value = fragment_or_null(record, col);
            if (detail::fragment_is_null(value)) {
                any_null = true;
                continue;
            }
            any_value = true;
            if (value == "true" || value == "false") {
                all_int = false;
                all_number = false;
            } else if (detail::fragment_is_int(value)) {
                all_bool = false;
            } else if (detail::fragment_is_number(value)) {
                all_bool = false;
                all_int = false;
            } else {
                all_int = all_number = all_bool = false;
            }
        }
        if (!any_value) {
            column_dtype[col] = kObject;
        } else if (all_bool) {
            column_dtype[col] = any_null ? kObject : kBool;
        } else if (all_int) {
            column_dtype[col] = any_null ? kFloat : kInt;
        } else if (all_number) {
            column_dtype[col] = kFloat;
        } else {
            column_dtype[col] = kObject;
        }
    }
    const auto concat_value = [&](const DocumentBatch::Record& record,
                                  const std::string& col) {
        const std::string value = fragment_or_null(record, col);
        const ColumnDtype dtype = column_dtype[col];
        if (dtype == kFloat) {
            // float64 .astype(str): nulls render "nan", every value via float repr.
            return detail::fragment_is_null(value)
                       ? std::string("nan")
                       : py_float_repr(detail::fragment_to_double(value));
        }
        if (dtype == kInt) {
            return value;  // int64 .astype(str): the plain decimal spelling
        }
        return detail::fragment_to_py_str(value);  // object: nulls render "None"
    };

    // Modern pandas sort_values on multiple columns orders mixed-type keys without
    // raising (numbers first, then strings); fragment_less mirrors that.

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
            key.push_back(key_token(fragment_or_null(*record, col)));
        }
        if (groups.empty() || group_keys.back() != key) {
            groups.emplace_back();
            group_keys.push_back(key);
        }
        groups.back().push_back(record);
    }

    // groupby(...).agg(...).reset_index() puts the key columns first, then the
    // remaining columns in their original order.
    result.columns = groupby;
    for (const auto& col : columns) {
        if (!contains(groupby, col)) {
            result.columns.push_back(col);
        }
    }

    for (std::size_t g = 0; g < groups.size(); ++g) {
        const auto& group = groups[g];
        DocumentBatch::Record merged;
        std::string merged_text;
        for (const auto& col : columns) {
            if (contains(groupby, col)) {
                // The reset_index key column carries the column dtype: a float64
                // key renders via repr ("5.0"), not the raw input spelling.
                const std::string raw = fragment_or_null(*group.front(), col);
                merged[col] = column_dtype[col] == kFloat && !detail::fragment_is_null(raw)
                                  ? py_float_repr(detail::fragment_to_double(raw))
                                  : raw;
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
                const ColumnDtype dtype = column_dtype[col];
                if (dtype == kInt) {
                    // int64 "sum" accumulates in int64 (wrapping, like numpy).
                    long long int_sum = 0;
                    for (const auto* record : group) {
                        int_sum = static_cast<long long>(
                            static_cast<unsigned long long>(int_sum) +
                            static_cast<unsigned long long>(
                                detail::fragment_to_int(fragment_or_null(*record, col))));
                    }
                    merged[col] = std::to_string(int_sum);
                } else if (dtype == kFloat) {
                    // NaN is skipped; an all-null group sums to 0.0.
                    double float_sum = 0.0;
                    for (const auto* record : group) {
                        const std::string value = fragment_or_null(*record, col);
                        if (!detail::fragment_is_null(value)) {
                            float_sum += detail::fragment_to_double(value);
                        }
                    }
                    merged[col] = py_float_repr(float_sum);
                } else if (dtype == kBool) {
                    long long count = 0;
                    for (const auto* record : group) {
                        if (fragment_or_null(*record, col) == "true") {
                            ++count;
                        }
                    }
                    merged[col] = std::to_string(count);
                } else {
                    // object "sum" is Python-level: strings concatenate, numbers add
                    // (ints stay int), and a null-only group is the int 0.
                    std::string string_sum;
                    bool string_mode = false;
                    long long int_sum = 0;
                    double float_sum = 0.0;
                    bool number_mode = false;
                    bool any_float = false;
                    for (const auto* record : group) {
                        const std::string value = fragment_or_null(*record, col);
                        if (detail::fragment_is_null(value)) {
                            continue;
                        }
                        if (detail::fragment_is_string(value)) {
                            if (number_mode) {
                                throw std::invalid_argument(
                                    "unsupported operand type(s) for +: 'int' and 'str'");
                            }
                            string_mode = true;
                            string_sum += decode_json_string(value);
                        } else if (detail::fragment_is_number(value)) {
                            if (string_mode) {
                                throw std::invalid_argument(
                                    "unsupported operand type(s) for +: 'str' and 'int'");
                            }
                            number_mode = true;
                            if (detail::fragment_is_int(value)) {
                                int_sum = static_cast<long long>(
                                    static_cast<unsigned long long>(int_sum) +
                                    static_cast<unsigned long long>(
                                        detail::fragment_to_int(value)));
                                float_sum += static_cast<double>(detail::fragment_to_int(value));
                            } else {
                                any_float = true;
                                float_sum += detail::fragment_to_double(value);
                            }
                        } else {
                            throw std::invalid_argument("unsupported operand type(s) for +: 'int' and '" +
                                                        std::string(value == "true" || value == "false"
                                                                        ? "bool"
                                                                        : "list"));
                        }
                    }
                    if (string_mode) {
                        merged[col] = detail::py_json_quote(string_sum);
                    } else if (number_mode) {
                        merged[col] = any_float ? py_float_repr(float_sum)
                                                : std::to_string(int_sum);
                    } else {
                        merged[col] = "0";
                    }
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
