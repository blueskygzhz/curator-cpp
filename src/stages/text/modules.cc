// Ports of the pandas stages in upstream nemo_curator/stages/text/modules/.

#include "curator/stages/text/modules.h"

#include <algorithm>
#include <cstdlib>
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
        const double da = fragment_to_double(a);
        const double db = fragment_to_double(b);
        if (da != db) {
            return da < db;
        }
        return false;
    }
    if (a_num != b_num) {
        // Mixed types raise when pandas sorts; grouping them deterministically keeps the
        // port total. Documented deviation: parity rows use homogeneous key types.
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
    if (batch.records.empty()) {
        return batch;
    }

    // pandas groupby(document_id) uses dropna=True: rows with a missing/null document
    // id never appear in the output. Mixed-type keys raise when pandas sorts them.
    std::vector<IndexedRecord> order;
    order.reserve(batch.records.size());
    {
        std::vector<std::string> keys;
        for (std::size_t i = 0; i < batch.records.size(); ++i) {
            const auto it = batch.records[i].find(document_id_field);
            if (it == batch.records[i].end() || it->second == "null") {
                continue;
            }
            keys.push_back(it->second);
            order.push_back({&batch.records[i], i});
        }
        detail::fragment_sort_check(keys);
    }
    if (order.empty()) {
        DocumentBatch out;
        out.columns = columns;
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
    out.columns = columns;
    const auto segment_col = std::find(out.columns.begin(), out.columns.end(), segment_id_field);
    if (drop_segment_id_field && segment_col != out.columns.end()) {
        out.columns.erase(segment_col);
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
    // stay object upstream).
    const bool text_numeric = [&] {
        bool any_value = false;
        bool all_numeric = true;
        for (const auto& record : batch.records) {
            const auto it = record.find(text_field);
            if (it == record.end() || fragment_is_null(it->second)) {
                continue;
            }
            any_value = true;
            if (!is_json_number(it->second)) {
                all_numeric = false;
            }
        }
        return any_value && all_numeric;
    }();
    const auto astype_str = [&](const std::string& fragment) {
        if (fragment_is_null(fragment)) {
            return text_numeric ? std::string("nan") : std::string("None");
        }
        return fragment_to_py_str(fragment);
    };

    if (!has_max_length) {
        // Within each key-run of the (segment_id-sorted, key-sorted) order, join texts and
        // keep the first occurrence of every other non-key column.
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
            DocumentBatch::Record first;
            bool have_first = false;
            for (std::size_t i = run_begin; i < run_end; ++i) {
                const DocumentBatch::Record& record = *order[group_order[i]].record;
                if (!have_first) {
                    first = record;
                    have_first = true;
                }
                const std::string value = raw_text(record);
                if (i != run_begin) {
                    joined += separator;
                }
                joined += astype_str(value);
            }
            if (have_first) {
                first[text_field] = encode_json_string(joined);
                if (drop_segment_id_field) {
                    first.erase(segment_id_field);
                }
                out.records.push_back(std::move(first));
            }
            run_begin = run_end;
        }
        return out;
    }

    // max_length path: the upstream accumulator over each document's sorted segments.
    // Null text mirrors Python: a lone null segment commits as null; concatenating it
    // raises "unsupported operand type(s) for +: 'NoneType' and 'str'".
    const auto text_must_be_str = [&](const DocumentBatch::Record& record,
                                      bool accumulator_side) -> std::string {
        const std::string fragment = raw_text(record);
        if (fragment == "null") {
            throw std::invalid_argument(
                std::string("unsupported operand type(s) for +: ") +
                (accumulator_side ? "'NoneType' and 'str'" : "'str' and 'NoneType'"));
        }
        return decode_json_string(fragment);
    };
    const std::size_t separator_len = code_points_of(separator).size();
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
        bool acc_length_is_int = true;
        bool acc_text_is_null = false;
        double acc_length = 0.0;
        std::string acc_text;
        DocumentBatch::Record acc_row;
        long long segment_counter = 0;
        const auto commit = [&]() {
            DocumentBatch::Record committed = acc_row;
            committed[text_field] = acc_text_is_null ? "null" : encode_json_string(acc_text);
            committed[length_field] = acc_length_is_int
                                          ? std::to_string(static_cast<long long>(acc_length))
                                          : py_float_repr(acc_length);
            committed[segment_id_field] = std::to_string(segment_counter);
            ++segment_counter;
            if (drop_segment_id_field) {
                committed.erase(segment_id_field);
            }
            out.records.push_back(std::move(committed));
        };
        for (std::size_t i = run_begin; i < run_end; ++i) {
            const DocumentBatch::Record& record = *order[group_order[i]].record;
            const auto len_it = record.find(length_field);
            if (len_it == record.end() || !is_json_number(len_it->second)) {
                throw std::invalid_argument("length column must contain numbers");
            }
            const bool len_is_int = is_json_int(len_it->second);
            const double row_length = len_is_int ? static_cast<double>(fragment_to_int(len_it->second))
                                                 : fragment_to_double(len_it->second);
            if (!accumulating) {
                const std::string fragment = raw_text(record);
                acc_text_is_null = fragment == "null";
                acc_text = acc_text_is_null ? std::string() : decode_json_string(fragment);
                acc_length = row_length;
                acc_length_is_int = len_is_int;
                acc_row = record;
                accumulating = true;
                continue;
            }
            const double proposed = acc_length + row_length + static_cast<double>(separator_len);
            if (proposed <= static_cast<double>(max_length)) {
                if (acc_text_is_null) {
                    throw std::invalid_argument(
                        "unsupported operand type(s) for +: 'NoneType' and 'str'");
                }
                acc_text += separator + text_must_be_str(record, false);
                acc_length = proposed;
                acc_length_is_int = acc_length_is_int && len_is_int;
            } else {
                commit();
                const std::string fragment = raw_text(record);
                acc_text_is_null = fragment == "null";
                acc_text = acc_text_is_null ? std::string() : decode_json_string(fragment);
                acc_length = row_length;
                acc_length_is_int = len_is_int;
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
