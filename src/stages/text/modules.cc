// Ports of the pandas stages in upstream nemo_curator/stages/text/modules/.

#include "curator/stages/text/modules.h"

#include <algorithm>
#include <cstdlib>
#include <limits>
#include <stdexcept>
#include <utility>

#include "curator/backends/utils.h"
#include "curator/python_semantics.h"
#include "curator/stages/detail/fragments.h"
#include "curator/stages/text/io/jsonl.h"

namespace curator {

namespace {

bool is_json_string(const std::string& fragment) {
    return !fragment.empty() && fragment[0] == '"';
}

bool fragment_is_null(const std::string& fragment) {
    return fragment == "null";
}

bool is_json_number(const std::string& fragment) {
    return !fragment.empty() &&
           (fragment[0] == '-' || (fragment[0] >= '0' && fragment[0] <= '9'));
}

bool is_json_int(const std::string& fragment) {
    if (!is_json_number(fragment)) {
        return false;
    }
    for (const char c : fragment) {
        if (c < '0' || c > '9') {
            if (c != '-') {
                return false;
            }
        }
    }
    return true;
}

// Python str() of the JSON value a fragment decodes to (pandas .astype(str)).
std::string fragment_to_py_str(const std::string& fragment) {
    if (fragment.empty()) {
        return "";
    }
    if (fragment == "null") {
        return "None";
    }
    if (fragment == "true") {
        return "True";
    }
    if (fragment == "false") {
        return "False";
    }
    if (is_json_string(fragment)) {
        return decode_json_string(fragment);
    }
    if (is_json_int(fragment)) {
        return fragment;
    }
    if (is_json_number(fragment)) {
        return py_float_repr(std::strtod(fragment.c_str(), nullptr));
    }
    return fragment;
}

double fragment_to_double(const std::string& fragment) {
    return std::strtod(fragment.c_str(), nullptr);
}

long long fragment_to_int(const std::string& fragment) {
    return std::strtoll(fragment.c_str(), nullptr, 10);
}

// Total ordering for homogeneous sort keys (numbers numerically, strings by code points).
bool fragment_less(const std::string& a, const std::string& b) {
    const bool a_num = is_json_number(a);
    const bool b_num = is_json_number(b);
    if (a_num && b_num) {
        if (is_json_int(a) && is_json_int(b)) {
            return fragment_to_int(a) < fragment_to_int(b);
        }
        // Mixed int/float compares exactly like CPython: widen through long double
        // (lossless for int64) so 9007199254740993 and 9007199254740992.0 stay
        // distinct even though both collapse to the same double.
        const long double da =
            is_json_int(a) ? static_cast<long double>(fragment_to_int(a))
                           : static_cast<long double>(fragment_to_double(a));
        const long double db =
            is_json_int(b) ? static_cast<long double>(fragment_to_int(b))
                           : static_cast<long double>(fragment_to_double(b));
        return da < db;
    }
    if (a_num != b_num) {
        // pandas groupby/sort order numbers before strings without raising; a lone
        // sort_values on a mixed column raises instead (checked via fragment_sort_check).
        return a_num;
    }
    return decode_json_string(a) < decode_json_string(b);
}

struct IndexedRecord {
    const DocumentBatch::Record* record;
    std::size_t index;  // stable position
};

std::vector<unsigned> code_points_of(const std::string& text) {
    std::vector<unsigned> out;
    for (std::size_t i = 0; i < text.size();) {
        out.push_back(next_utf8_code_point(text, i));
    }
    return out;
}

}  // namespace

DocumentBatch DocumentSplitter::process(const DocumentBatch& batch,
                                        const std::vector<std::string>& columns) const {
    if (separator.empty()) {
        throw std::invalid_argument("empty separator");
    }
    DocumentBatch out;
    out.columns = columns;
    if (std::find(out.columns.begin(), out.columns.end(), segment_id_field) == out.columns.end()) {
        out.columns.push_back(segment_id_field);
    }
    for (const auto& record : batch.records) {
        const auto it = record.find(text_field);
        if (it == record.end() || it->second == "null" || !is_json_string(it->second)) {
            // pandas' forgiving .str accessor maps null/non-string text to NaN: a single
            // segment whose text becomes null.
            DocumentBatch::Record row = record;
            row[text_field] = "null";
            row[segment_id_field] = "0";
            out.records.push_back(std::move(row));
            continue;
        }
        const std::string text = decode_json_string(it->second);
        std::vector<std::string> segments;
        std::size_t begin = 0;
        while (true) {
            const std::size_t pos = text.find(separator, begin);
            if (pos == std::string::npos) {
                segments.push_back(text.substr(begin));
                break;
            }
            segments.push_back(text.substr(begin, pos - begin));
            begin = pos + separator.size();
        }
        for (std::size_t i = 0; i < segments.size(); ++i) {
            DocumentBatch::Record row = record;
            row[text_field] = encode_json_string(segments[i]);
            row[segment_id_field] = std::to_string(i);
            out.records.push_back(std::move(row));
        }
    }
    return out;
}

DocumentBatch DocumentJoiner::process(const DocumentBatch& batch,
                                      const std::vector<std::string>& columns) const {
    if (has_max_length != has_length_field) {
        if (has_max_length) {
            throw std::invalid_argument("max_length is specified but length_field is not");
        }
        throw std::invalid_argument("length_field is specified but max_length is not");
    }
    // pandas raises KeyError the first time a missing column is touched: sort_values
    // (segment_id) before groupby (document_id) on the plain path, groupby first on
    // the max_length path; text/length are touched per row afterwards. str(KeyError)
    // is the repr of the field name. An empty batch returns before any column is
    // touched (upstream `if df.empty: return batch`).
    if (batch.records.empty()) {
        return batch;
    }
    const auto require_column = [&](const std::string& field) {
        if (std::find(columns.begin(), columns.end(), field) == columns.end()) {
            throw std::runtime_error("'" + field + "'");
        }
    };
    if (has_max_length) {
        require_column(document_id_field);
        require_column(segment_id_field);
        require_column(text_field);
        require_column(length_field);
    } else {
        require_column(segment_id_field);
        require_column(document_id_field);
        require_column(text_field);
    }

    // pandas groupby(document_id) uses dropna=True: rows with a missing/null document
    // id never appear in the output. Mixed-type keys do not raise in groupby (modern
    // pandas orders numbers before strings); the sort below mirrors that.
    std::vector<IndexedRecord> order;
    order.reserve(batch.records.size());
    for (std::size_t i = 0; i < batch.records.size(); ++i) {
        const auto it = batch.records[i].find(document_id_field);
        if (it == batch.records[i].end() || it->second == "null") {
            continue;
        }
        order.push_back({&batch.records[i], i});
    }
    if (order.empty()) {
        DocumentBatch out;
        if (has_max_length) {
            out.columns = columns;
        } else {
            out.columns.push_back(document_id_field);
            for (const auto& col : columns) {
                if (col != document_id_field) {
                    out.columns.push_back(col);
                }
            }
        }
        const auto segment_col = std::find(out.columns.begin(), out.columns.end(), segment_id_field);
        if (drop_segment_id_field && segment_col != out.columns.end()) {
            out.columns.erase(segment_col);
        }
        return out;
    }

    // Sort rows by segment_id; pandas sort_values(ascending, na_position="last").
    // Numbers sort numerically and strings lexicographically (by code points);
    // mixed kinds raise the pandas TypeError (checked above for document ids;
    // segment ids are checked here).
    {
        std::vector<std::string> segment_keys;
        for (const auto& item : order) {
            const auto it = item.record->find(segment_id_field);
            if (it != item.record->end()) {
                segment_keys.push_back(it->second);
            }
        }
        detail::fragment_sort_check(segment_keys);
    }
    std::stable_sort(order.begin(), order.end(),
                     [&](const IndexedRecord& a, const IndexedRecord& b) {
                         const auto a_it = a.record->find(segment_id_field);
                         const auto b_it = b.record->find(segment_id_field);
                         const bool a_ok = a_it != a.record->end() && !fragment_is_null(a_it->second);
                         const bool b_ok = b_it != b.record->end() && !fragment_is_null(b_it->second);
                         if (a_ok != b_ok) {
                             return a_ok;  // non-null first (na_position="last")
                         }
                         if (!a_ok) {
                             return a.index < b.index;
                         }
                         if (fragment_less(a_it->second, b_it->second)) {
                             return true;
                         }
                         if (fragment_less(b_it->second, a_it->second)) {
                             return false;
                         }
                         return a.index < b.index;
                     });

    // Group by document id, groups in sorted-key order (pandas groupby sort=True).
    std::vector<std::size_t> group_order(order.size());
    for (std::size_t i = 0; i < order.size(); ++i) {
        group_order[i] = i;
    }
    const auto key_of = [&](const IndexedRecord& item) -> const std::string* {
        const auto it = item.record->find(document_id_field);
        return it == item.record->end() || it->second == "null" ? nullptr : &it->second;
    };
    std::stable_sort(group_order.begin(), group_order.end(), [&](std::size_t a, std::size_t b) {
        const std::string* ka = key_of(order[a]);
        const std::string* kb = key_of(order[b]);
        if (ka == nullptr || kb == nullptr) {
            if (ka == kb) {
                return a < b;
            }
            return kb == nullptr;  // missing keys last
        }
        if (fragment_less(*ka, *kb)) {
            return true;
        }
        if (fragment_less(*kb, *ka)) {
            return false;
        }
        return a < b;
    });

    DocumentBatch out;
    const auto drop_segment_col = [&](std::vector<std::string>& cols) {
        const auto segment_col = std::find(cols.begin(), cols.end(), segment_id_field);
        if (drop_segment_id_field && segment_col != cols.end()) {
            cols.erase(segment_col);
        }
    };
    if (has_max_length) {
        // The max_length path concats per-group DataFrames built from the original
        // rows, so the original column order survives.
        out.columns = columns;
        drop_segment_col(out.columns);
    } else {
        // groupby(document_id, as_index=False).agg(...) puts the key column first,
        // then the remaining columns in their original order.
        out.columns.push_back(document_id_field);
        for (const auto& col : columns) {
            if (col != document_id_field) {
                out.columns.push_back(col);
            }
        }
        drop_segment_col(out.columns);
    }

    // The no-max_length path stringifies every text value (pandas .astype(str)); the
    // max_length path concatenates raw strings, where null raises the Python TypeError.
    const auto raw_text = [&](const DocumentBatch::Record& record) -> std::string {
        const auto it = record.find(text_field);
        return it == record.end() ? std::string("null") : it->second;
    };

    // pandas dtype inference for .astype(str): a text column whose non-null values
    // are all numeric is a numeric dtype, so nulls render "nan"; otherwise the
    // column is object dtype and nulls render "None" (bool/mixed columns with nulls
    // stay object upstream). A numeric column with any null or any float value is
    // float64, so every value renders via float repr ("5" becomes "5.0").
    bool text_numeric = false;
    bool text_float = false;
    {
        bool any_value = false;
        bool all_numeric = true;
        bool any_null = false;
        bool any_float = false;
        for (const auto& record : batch.records) {
            const auto it = record.find(text_field);
            if (it == record.end() || fragment_is_null(it->second)) {
                any_null = true;
                continue;
            }
            any_value = true;
            if (!is_json_number(it->second)) {
                all_numeric = false;
            } else if (!is_json_int(it->second)) {
                any_float = true;
            }
        }
        text_numeric = any_value && all_numeric;
        text_float = text_numeric && (any_null || any_float);
    }
    const auto astype_str = [&](const std::string& fragment) {
        if (fragment_is_null(fragment)) {
            return text_numeric ? std::string("nan") : std::string("None");
        }
        if (text_float && is_json_number(fragment)) {
            return py_float_repr(fragment_to_double(fragment));
        }
        return fragment_to_py_str(fragment);
    };

    if (!has_max_length) {
        // Within each key-run of the (segment_id-sorted, key-sorted) order, join the
        // texts; every other column (document_id included as the group key) uses the
        // pandas "first" aggregation: the first non-null value, null when all are null.
        std::size_t run_begin = 0;
        while (run_begin < group_order.size()) {
            std::size_t run_end = run_begin + 1;
            const std::string* key = key_of(order[group_order[run_begin]]);
            while (run_end < group_order.size()) {
                const std::string* next = key_of(order[group_order[run_end]]);
                if ((key == nullptr) != (next == nullptr) ||
                    (key != nullptr && (fragment_less(*key, *next) || fragment_less(*next, *key)))) {
                    break;
                }
                ++run_end;
            }
            std::string joined;
            for (std::size_t i = run_begin; i < run_end; ++i) {
                const DocumentBatch::Record& record = *order[group_order[i]].record;
                if (i != run_begin) {
                    joined += separator;
                }
                joined += astype_str(raw_text(record));
            }
            DocumentBatch::Record first;
            for (const auto& col : columns) {
                if (col == text_field) {
                    continue;
                }
                first[col] = "null";
                for (std::size_t i = run_begin; i < run_end; ++i) {
                    const DocumentBatch::Record& record = *order[group_order[i]].record;
                    const auto it = record.find(col);
                    const std::string value = it == record.end() ? "null" : it->second;
                    if (!fragment_is_null(value)) {
                        first[col] = value;
                        break;
                    }
                }
            }
            first[text_field] = encode_json_string(joined);
            if (drop_segment_id_field) {
                first.erase(segment_id_field);
            }
            out.records.push_back(std::move(first));
            run_begin = run_end;
        }
        return out;
    }

    // max_length path: the upstream accumulator over each document's sorted segments.
    // A lone segment commits its raw text (null stays null, numbers stay numbers);
    // concatenation evaluates `acc + separator` first and raises the Python TypeError
    // for non-string operands. Lengths follow numpy semantics: int64 columns wrap on
    // overflow, nulls are NaN (a NaN proposal never fits), bools add as 0/1.
    const auto python_type_name = [](const std::string& fragment) -> std::string {
        if (fragment_is_null(fragment)) {
            return "NoneType";
        }
        if (fragment == "true" || fragment == "false") {
            return "bool";
        }
        if (is_json_int(fragment)) {
            return "int";
        }
        if (is_json_number(fragment)) {
            return "float";
        }
        if (!fragment.empty() && fragment.front() == '[') {
            return "list";
        }
        if (!fragment.empty() && fragment.front() == '{') {
            return "dict";
        }
        return "str";
    };
    const auto concat_error = [&](const std::string& left, const std::string& right) {
        throw std::invalid_argument("unsupported operand type(s) for +: '" +
                                    python_type_name(left) + "' and '" +
                                    python_type_name(right) + "'");
    };
    const std::size_t separator_len = code_points_of(separator).size();
    const auto add_wrap = [](long long a, long long b) {
        return static_cast<long long>(static_cast<unsigned long long>(a) +
                                      static_cast<unsigned long long>(b));
    };
    std::size_t run_begin = 0;
    while (run_begin < group_order.size()) {
        std::size_t run_end = run_begin + 1;
        const std::string* key = key_of(order[group_order[run_begin]]);
        while (run_end < group_order.size()) {
            const std::string* next = key_of(order[group_order[run_end]]);
            if ((key == nullptr) != (next == nullptr) ||
                (key != nullptr && (fragment_less(*key, *next) || fragment_less(*next, *key)))) {
                break;
            }
            ++run_end;
        }
        bool accumulating = false;
        bool acc_len_int = true;   // all lengths so far are ints (exact int64 accumulation)
        bool acc_len_nan = false;  // a null length entered the accumulator
        long long acc_len_i = 0;
        double acc_len_f = 0.0;
        std::string acc_len_bool;      // raw bool fragment, committed as-is until arithmetic
        std::string acc_text_fragment;  // raw fragment, committed as-is
        std::string acc_text;           // decoded text, valid only when the fragment is a string
        bool acc_text_is_string = false;
        DocumentBatch::Record acc_row;
        long long segment_counter = 0;
        const auto commit = [&]() {
            DocumentBatch::Record committed = acc_row;
            committed[text_field] = acc_text_fragment;
            if (!acc_len_bool.empty()) {
                committed[length_field] = acc_len_bool;  // numpy bool_ serializes as true/false
            } else if (acc_len_nan) {
                committed[length_field] = "null";  // NaN serializes as null
            } else if (acc_len_int) {
                committed[length_field] = std::to_string(acc_len_i);
            } else {
                committed[length_field] = py_float_repr(acc_len_f);
            }
            committed[segment_id_field] = std::to_string(segment_counter);
            ++segment_counter;
            if (drop_segment_id_field) {
                committed.erase(segment_id_field);
            }
            out.records.push_back(std::move(committed));
        };
        for (std::size_t i = run_begin; i < run_end; ++i) {
            const DocumentBatch::Record& record = *order[group_order[i]].record;
            const std::string fragment = raw_text(record);
            const auto len_it = record.find(length_field);
            const std::string len_fragment =
                len_it == record.end() ? std::string("null") : len_it->second;
            bool row_len_int = false;
            bool row_len_nan = false;
            long long row_len_i = 0;
            double row_len_f = 0.0;
            if (len_it != record.end() && is_json_int(len_fragment)) {
                row_len_int = true;
                row_len_i = fragment_to_int(len_fragment);
                row_len_f = static_cast<double>(row_len_i);
            } else if (len_it != record.end() &&
                       (len_fragment == "true" || len_fragment == "false")) {
                row_len_int = true;
                row_len_i = len_fragment == "true" ? 1 : 0;
                row_len_f = static_cast<double>(row_len_i);
            } else if (len_it != record.end() && is_json_number(len_fragment)) {
                row_len_f = fragment_to_double(len_fragment);
            } else if (len_it == record.end() || fragment_is_null(len_fragment)) {
                row_len_nan = true;
            } else {
                // accumulator_length + row[length_field] raises before len(separator).
                concat_error(acc_len_int && !acc_len_nan ? std::string("0") : std::string("0.0"),
                             len_fragment);
            }
            if (!accumulating) {
                acc_text_fragment = fragment;
                acc_text_is_string = detail::fragment_is_string(fragment);
                acc_text = acc_text_is_string ? decode_json_string(fragment) : std::string();
                acc_len_int = row_len_int;
                acc_len_nan = row_len_nan;
                acc_len_i = row_len_i;
                acc_len_f = row_len_f;
                acc_len_bool = (len_it != record.end() &&
                                (len_fragment == "true" || len_fragment == "false"))
                                   ? len_fragment
                                   : std::string();
                acc_row = record;
                accumulating = true;
                continue;
            }
            bool fits;
            long long proposed_i = 0;
            double proposed_f = 0.0;
            if (acc_len_int && !acc_len_nan && row_len_int) {
                proposed_i = add_wrap(add_wrap(acc_len_i, row_len_i),
                                      static_cast<long long>(separator_len));
                fits = proposed_i <= max_length;  // numpy int64 vs Python int: exact
            } else {
                const double acc_as_double =
                    acc_len_nan ? std::numeric_limits<double>::quiet_NaN()
                                : (acc_len_int ? static_cast<double>(acc_len_i) : acc_len_f);
                proposed_f = acc_as_double + (row_len_nan ? std::numeric_limits<double>::quiet_NaN()
                                                          : row_len_f) +
                             static_cast<double>(separator_len);
                fits = proposed_f <= static_cast<double>(max_length);  // NaN never fits
            }
            if (fits) {
                if (!acc_text_is_string) {
                    concat_error(acc_text_fragment, encode_json_string(separator));
                }
                if (!detail::fragment_is_string(fragment)) {
                    concat_error(encode_json_string(separator), fragment);
                }
                acc_text += separator + decode_json_string(fragment);
                acc_text_fragment = encode_json_string(acc_text);
                acc_len_bool.clear();  // bool + anything is an int in numpy
                if (acc_len_int && !acc_len_nan && row_len_int) {
                    acc_len_i = proposed_i;
                } else {
                    acc_len_int = false;
                    acc_len_f = proposed_f;
                }
                acc_len_nan = acc_len_nan || row_len_nan;
            } else {
                commit();
                acc_text_fragment = fragment;
                acc_text_is_string = detail::fragment_is_string(fragment);
                acc_text = acc_text_is_string ? decode_json_string(fragment) : std::string();
                acc_len_int = row_len_int;
                acc_len_nan = row_len_nan;
                acc_len_i = row_len_i;
                acc_len_f = row_len_f;
                acc_len_bool = (len_it != record.end() &&
                                (len_fragment == "true" || len_fragment == "false"))
                                   ? len_fragment
                                   : std::string();
                acc_row = record;
            }
        }
        if (accumulating) {
            commit();
        }
        run_begin = run_end;
    }
    return out;
}

std::vector<std::string> AddId::make_ids(const std::vector<std::string>& batch_columns,
                                         std::size_t row_count,
                                         const std::string& task_id) const {
    if (std::find(batch_columns.begin(), batch_columns.end(), id_field) != batch_columns.end() &&
        !overwrite) {
        throw std::invalid_argument("Column '" + id_field +
                                    "' already exists. Set overwrite=True to replace it.");
    }
    const std::string prefix = has_id_prefix ? id_prefix + "_" + task_id : task_id;
    std::vector<std::string> ids;
    ids.reserve(row_count);
    for (std::size_t i = 0; i < row_count; ++i) {
        ids.push_back(prefix + "_" + std::to_string(i));
    }
    return ids;
}

}  // namespace curator
