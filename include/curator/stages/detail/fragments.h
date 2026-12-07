#ifndef CURATOR_STAGES_DETAIL_FRAGMENTS_H
#define CURATOR_STAGES_DETAIL_FRAGMENTS_H

// Shared helpers for ports that operate on the port's raw-JSON-fragment records
// (a fragment is the raw JSON text of one value; DocumentBatch records map column
// names to fragments). Replicates the Python value semantics the upstream pandas
// code relies on. Duplicates a few file-local helpers in stages/text/modules.cc;
// kept header-only so new translation units can share them.

#include <cstdio>
#include <cstdlib>
#include <stdexcept>
#include <string>
#include <vector>

#include "curator/backends/utils.h"
#include "curator/stages/text/io/jsonl.h"

namespace curator {
namespace detail {

inline bool fragment_is_string(const std::string& f) {
    return !f.empty() && f[0] == '"';
}
inline bool fragment_is_number(const std::string& f) {
    return !f.empty() && (f[0] == '-' || (f[0] >= '0' && f[0] <= '9'));
}
inline bool fragment_is_int(const std::string& f) {
    if (!fragment_is_number(f)) {
        return false;
    }
    for (const char c : f) {
        if ((c < '0' || c > '9') && c != '-') {
            return false;
        }
    }
    return true;
}
inline bool fragment_is_null(const std::string& f) {
    return f == "null";
}
inline bool fragment_is_object(const std::string& f) {
    return !f.empty() && f[0] == '{';
}
inline bool fragment_is_array(const std::string& f) {
    return !f.empty() && f[0] == '[';
}

// Python str() of the JSON value a fragment decodes to (pandas .astype(str)).
inline std::string fragment_to_py_str(const std::string& f) {
    if (f.empty()) {
        return "";
    }
    if (f == "null") {
        return "None";
    }
    if (f == "true") {
        return "True";
    }
    if (f == "false") {
        return "False";
    }
    if (fragment_is_string(f)) {
        return decode_json_string(f);
    }
    if (fragment_is_int(f)) {
        return f;
    }
    if (fragment_is_number(f)) {
        return py_float_repr(std::strtod(f.c_str(), nullptr));
    }
    return f;
}

inline double fragment_to_double(const std::string& f) {
    return std::strtod(f.c_str(), nullptr);
}
inline long long fragment_to_int(const std::string& f) {
    return std::strtoll(f.c_str(), nullptr, 10);
}

// Classification for pandas sort semantics: numbers are mutually comparable, as are
// strings; nulls are not keys (groupby dropna / sort na_position); anything else
// mixed raises CPython's "'<' not supported between instances of ..." TypeError.
enum FragmentSortKind { kSortNull, kSortNumber, kSortString, kSortOther };

inline FragmentSortKind fragment_sort_kind(const std::string& f) {
    if (fragment_is_null(f)) {
        return kSortNull;
    }
    if (fragment_is_number(f)) {
        return kSortNumber;
    }
    if (fragment_is_string(f)) {
        return kSortString;
    }
    return kSortOther;
}

// Total ordering for homogeneous sort keys: nulls last (pandas na_position), numbers
// numerically, strings by decoded code points. Callers must reject mixed kinds with
// pandas_mixed_sort_error before sorting (pandas raises there).
inline bool fragment_less(const std::string& a, const std::string& b) {
    const bool a_null = fragment_is_null(a);
    const bool b_null = fragment_is_null(b);
    if (a_null != b_null) {
        return b_null;
    }
    const bool a_num = fragment_is_number(a);
    const bool b_num = fragment_is_number(b);
    if (a_num && b_num) {
        if (fragment_is_int(a) && fragment_is_int(b)) {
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
        return a_num;
    }
    return decode_json_string(a) < decode_json_string(b);
}

// Python type name of the JSON value a fragment decodes to.
inline std::string fragment_type_name(const std::string& f) {
    if (fragment_is_null(f)) {
        return "NoneType";
    }
    if (f == "true" || f == "false") {
        return "bool";
    }
    if (fragment_is_string(f)) {
        return "str";
    }
    if (fragment_is_object(f)) {
        return "dict";
    }
    if (fragment_is_array(f)) {
        return "list";
    }
    return fragment_is_int(f) ? "int" : "float";
}

inline std::string fragment_type_repr(const std::string& f) {
    return "<class '" + fragment_type_name(f) + "'>";
}

// pandas raises this TypeError when a sort/groupby encounters mixed-type keys; the
// type names follow CPython ('int'/'float' for numbers, 'str' for strings, the JSON
// type for anything else).
inline std::string pandas_mixed_sort_error(const std::string& a, const std::string& b) {
    return "'<' not supported between instances of '" + fragment_type_name(a) + "' and '" +
           fragment_type_name(b) + "'";
}

// Scans key fragments in order and throws std::invalid_argument with pandas'
// mixed-type message at the first number/non-number kind change (nulls skipped,
// numbers and strings each internally comparable).
inline void fragment_sort_check(const std::vector<std::string>& keys) {
    bool have_kind = false;
    FragmentSortKind kind = kSortNull;
    const std::string* previous = nullptr;
    for (const std::string& key : keys) {
        const FragmentSortKind current = fragment_sort_kind(key);
        if (current == kSortNull) {
            continue;
        }
        if (!have_kind) {
            kind = current;
            previous = &key;
            have_kind = true;
            continue;
        }
        if (current != kind) {
            throw std::invalid_argument(pandas_mixed_sort_error(key, *previous));
        }
    }
}

// Python repr() of a decoded string value (error messages): single quotes unless the
// value contains a single quote and no double quote; backslash/newline/carriage
// return/tab escaped. Non-printable code points are not escaped (documented
// deviation; parity uses printable ASCII here).
inline std::string py_repr_string(const std::string& value) {
    const bool has_single = value.find('\'') != std::string::npos;
    const bool has_double = value.find('"') != std::string::npos;
    const char quote = (has_single && !has_double) ? '"' : '\'';
    std::string out;
    out.push_back(quote);
    for (const char c : value) {
        if (c == '\\') {
            out += "\\\\";
        } else if (c == '\n') {
            out += "\\n";
        } else if (c == '\r') {
            out += "\\r";
        } else if (c == '\t') {
            out += "\\t";
        } else if (c == quote) {
            out.push_back('\\');
            out.push_back(c);
        } else {
            out.push_back(c);
        }
    }
    out.push_back(quote);
    return out;
}

// Python repr() of a raw fragment value (scalars used in upstream error messages).
inline std::string py_repr(const std::string& f) {
    if (fragment_is_null(f)) {
        return "None";
    }
    if (f == "true") {
        return "True";
    }
    if (f == "false") {
        return "False";
    }
    if (fragment_is_string(f)) {
        return py_repr_string(decode_json_string(f));
    }
    return f;
}

// Python repr() of a list of decoded strings: "['a', 'b']".
inline std::string py_repr_string_list(const std::vector<std::string>& values) {
    std::string out = "[";
    for (std::size_t i = 0; i < values.size(); ++i) {
        if (i) {
            out += ", ";
        }
        out += py_repr_string(values[i]);
    }
    out.push_back(']');
    return out;
}

// json.dumps(decoded string, ensure_ascii=False): '"' '\\' and the short escapes
// \b \f \n \r \t; other control characters below 0x20 as lowercase \u00xx;
// everything else (including non-ASCII) verbatim. Python does not escape '/'.
inline std::string py_json_quote(const std::string& value) {
    std::string out = "\"";
    for (std::size_t i = 0; i < value.size(); ++i) {
        const unsigned char c = static_cast<unsigned char>(value[i]);
        switch (c) {
            case '"': out += "\\\""; break;
            case '\\': out += "\\\\"; break;
            case '\b': out += "\\b"; break;
            case '\f': out += "\\f"; break;
            case '\n': out += "\\n"; break;
            case '\r': out += "\\r"; break;
            case '\t': out += "\\t"; break;
            default:
                if (c < 0x20) {
                    char buf[8];
                    std::snprintf(buf, sizeof(buf), "\\u%04x", c);
                    out += buf;
                } else {
                    out.push_back(static_cast<char>(c));
                }
        }
    }
    out.push_back('"');
    return out;
}

// json.dumps(value, ensure_ascii=False) with Python's default separators (", ",
// ": ") for a raw fragment. Object keys are emitted sorted (the port's object
// decoder is a std::map); Python preserves insertion order, which only matters
// when the dumped text itself is compared byte-wise (parity compares parsed
// values). Numbers pass through unnormalized (documented deviation for floats
// with non-canonical spellings).
inline std::string python_json_dumps(const std::string& f) {
    if (fragment_is_object(f)) {
        const JsonMap object = decode_json_object(f);
        std::string out = "{";
        bool first = true;
        for (const auto& entry : object) {
            if (!first) {
                out += ", ";
            }
            first = false;
            out += py_json_quote(entry.first);
            out += ": ";
            out += python_json_dumps(entry.second);
        }
        out.push_back('}');
        return out;
    }
    if (fragment_is_array(f)) {
        const std::vector<std::string> elements = decode_json_array(f);
        std::string out = "[";
        for (std::size_t i = 0; i < elements.size(); ++i) {
            if (i) {
                out += ", ";
            }
            out += python_json_dumps(elements[i]);
        }
        out.push_back(']');
        return out;
    }
    if (fragment_is_string(f)) {
        return py_json_quote(decode_json_string(f));
    }
    return f;
}

}  // namespace detail
}  // namespace curator

#endif  // CURATOR_STAGES_DETAIL_FRAGMENTS_H
