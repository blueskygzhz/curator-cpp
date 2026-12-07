// Port of tasks/interleaved.py build_source_ref / parse_source_ref.

#include "curator/tasks/interleaved.h"

#include "curator/python_semantics.h"
#include "curator/stages/detail/fragments.h"
#include "curator/stages/text/io/jsonl.h"

#include <cerrno>
#include <climits>
#include <cstdio>
#include <stdexcept>

namespace curator {
namespace {

// json.dumps(str, ensure_ascii=True): '"' '\\' and control characters are escaped, non-ASCII
// becomes \uXXXX (surrogate pairs above the BMP), '/' is left untouched.
void python_json_quote(const std::string& text, std::string& out) {
    out.push_back('"');
    for (std::size_t i = 0; i < text.size();) {
        const std::string::value_type c = text[i];
        if (c == '"' || c == '\\') {
            out.push_back('\\');
            out.push_back(c);
            ++i;
        } else if (c == '\b') {
            out += "\\b";
            ++i;
        } else if (c == '\f') {
            out += "\\f";
            ++i;
        } else if (c == '\n') {
            out += "\\n";
            ++i;
        } else if (c == '\r') {
            out += "\\r";
            ++i;
        } else if (c == '\t') {
            out += "\\t";
            ++i;
        } else if (static_cast<unsigned char>(c) < 0x20) {
            append_utf8_code_point(out, 0x5c);  // not reached: handled below via code point
            out += "u00";
            const char* digits = "0123456789abcdef";
            out.push_back(digits[(static_cast<unsigned char>(c) >> 4) & 0xf]);
            out.push_back(digits[static_cast<unsigned char>(c) & 0xf]);
            ++i;
        } else if (static_cast<unsigned char>(c) < 0x80) {
            out.push_back(c);
            ++i;
        } else {
            const unsigned code = next_utf8_code_point(text, i);
            if (code < 0x10000) {
                out += "\\u";
                const char* digits = "0123456789abcdef";
                for (int shift = 12; shift >= 0; shift -= 4) {
                    out.push_back(digits[(code >> shift) & 0xfu]);
                }
            } else {
                const unsigned adjusted = code - 0x10000;
                const unsigned high = 0xd800 + (adjusted >> 10);
                const unsigned low = 0xdc00 + (adjusted & 0x3ff);
                out += "\\u";
                const char* digits = "0123456789abcdef";
                for (int shift = 12; shift >= 0; shift -= 4) {
                    out.push_back(digits[(high >> shift) & 0xfu]);
                }
                out += "\\u";
                for (int shift = 12; shift >= 0; shift -= 4) {
                    out.push_back(digits[(low >> shift) & 0xfu]);
                }
            }
        }
    }
    out.push_back('"');
}

void append_nullable_string(std::string& out, bool set, const std::string& value) {
    if (!set) {
        out += "null";
    } else {
        python_json_quote(value, out);
    }
}

void append_nullable_int(std::string& out, bool set, long long value) {
    if (!set) {
        out += "null";
    } else {
        char buffer[32];
        std::snprintf(buffer, sizeof(buffer), "%lld", value);
        out += buffer;
    }
}

// int() coercion for the numeric locator fields: JSON ints pass through, floats truncate
// toward zero, bools become 0/1 and integer strings (optional sign, PEP 515 underscores)
// parse; anything else raises like Python's TypeError/ValueError.
long long python_int_coerce(const std::string& fragment) {
    if (fragment.empty()) {
        throw std::invalid_argument("int() argument must be a string or a number");
    }
    const char first = fragment[0];
    if (first == '"' || first == '\'') {
        const std::string text = decode_json_string(fragment);
        // int() strips the same whitespace set str.strip() uses.
        std::size_t begin = 0;
        std::size_t end = text.size();
        while (begin < end) {
            std::size_t i = begin;
            if (!is_python_whitespace(next_utf8_code_point(text, i))) {
                break;
            }
            begin = i;
        }
        while (end > begin) {
            std::size_t start = end - 1;
            while (start > begin && (static_cast<unsigned char>(text[start]) & 0xC0) == 0x80) {
                --start;
            }
            std::size_t i = start;
            if (i >= end || !is_python_whitespace(next_utf8_code_point(text, i)) || i != end) {
                break;
            }
            end = start;
        }
        std::string window = text.substr(begin, end - begin);
        // Python int(): optional sign, Unicode decimal digits (Nd), and PEP 515
        // underscores between digits. Python ints are arbitrary precision; the port
        // rejects values beyond long long instead of overflowing.
        std::size_t i = 0;
        bool negative = false;
        if (i < window.size() && (window[i] == '+' || window[i] == '-')) {
            negative = window[i] == '-';
            ++i;
        }
        const unsigned long long limit =
            static_cast<unsigned long long>(LLONG_MAX) + (negative ? 1ULL : 0ULL);
        unsigned long long value = 0;
        bool prev_digit = false;
        bool any_digit = false;
        for (; i < window.size();) {
            const unsigned code = next_utf8_code_point(window, i);
            const int digit = python_decimal_value(code);
            if (digit >= 0) {
                const unsigned u = static_cast<unsigned>(digit);
                if (value > (limit - u) / 10ULL) {
                    throw std::invalid_argument("int() result exceeds 64 bits");
                }
                value = value * 10ULL + u;
                prev_digit = true;
                any_digit = true;
            } else if (code == '_') {
                if (!prev_digit) {
                    throw std::invalid_argument("invalid literal for int()");
                }
                prev_digit = false;
            } else {
                throw std::invalid_argument("invalid literal for int()");
            }
        }
        if (!any_digit || !prev_digit) {
            throw std::invalid_argument("invalid literal for int()");
        }
        if (negative) {
            return value == static_cast<unsigned long long>(LLONG_MAX) + 1ULL
                       ? LLONG_MIN
                       : -static_cast<long long>(value);
        }
        return static_cast<long long>(value);
    }
    if (fragment == "true") {
        return 1;
    }
    if (fragment == "false") {
        return 0;
    }
    if (fragment == "null") {
        throw std::invalid_argument("int() argument must be a string or a number");
    }
    // Numeric: strtoll for integers, truncation toward zero for floats.
    char* end_ptr = nullptr;
    errno = 0;
    const long long as_int = std::strtoll(fragment.c_str(), &end_ptr, 10);
    if (end_ptr != nullptr && *end_ptr == '\0' && errno != ERANGE) {
        return as_int;
    }
    const double as_double = std::strtod(fragment.c_str(), &end_ptr);
    if (end_ptr != nullptr && *end_ptr == '\0') {
        // int(float) truncates toward zero; out-of-range conversion is UB in C++,
        // while Python produces an arbitrary-precision integer.
        if (as_double >= 9.3e18 || as_double <= -9.3e18) {
            throw std::invalid_argument("int() result exceeds 64 bits");
        }
        return static_cast<long long>(as_double);  // C++99 truncation matches int(float).
    }
    throw std::invalid_argument("invalid literal for int()");
}

}  // namespace

std::string build_source_ref(const SourceRef& ref) {
    std::string out = "{";
    out += "\"path\": ";
    append_nullable_string(out, ref.has_path, ref.path);
    out += ", \"member\": ";
    append_nullable_string(out, ref.has_member, ref.member);
    out += ", \"byte_offset\": ";
    append_nullable_int(out, ref.has_byte_offset, ref.byte_offset);
    out += ", \"byte_size\": ";
    append_nullable_int(out, ref.has_byte_size, ref.byte_size);
    if (ref.has_frame_index) {
        out += ", \"frame_index\": ";
        append_nullable_int(out, true, ref.frame_index);
    }
    out.push_back('}');
    return out;
}

// str() of a JSON value for the string locator fields: numbers render like Python
// (str(1e3) == "1000.0"), true/false become "True"/"False", containers their repr;
// null leaves the field unset.
static bool coerce_string_field(const std::string& fragment, std::string& out) {
    if (fragment == "null") {
        return false;
    }
    out = detail::fragment_to_py_str(fragment);
    return true;
}

SourceRef parse_source_ref(const std::string& text) {
    SourceRef ref;
    if (text.empty()) {
        // None / NaN / "" map to the all-null locator upstream.
        return ref;
    }
    const std::size_t first = text.find_first_not_of(" \t\n\r");
    if (first == std::string::npos) {
        // json.loads(" ") raises: only the empty string maps to null.
        throw std::invalid_argument("Expecting value: line 1 column 1 (char 0)");
    }
    if (text[first] != '{') {
        throw std::invalid_argument("source_ref must decode to a JSON object");
    }
    const DocumentBatch::Record record = decode_json_object(text);
    auto find_field = [&](const char* key) -> const std::string* {
        const auto it = record.find(key);
        return it == record.end() ? nullptr : &it->second;
    };
    const std::string* value;
    if ((value = find_field("path")) != nullptr) {
        ref.has_path = coerce_string_field(*value, ref.path);
    }
    if ((value = find_field("member")) != nullptr) {
        ref.has_member = coerce_string_field(*value, ref.member);
    }
    if ((value = find_field("byte_offset")) != nullptr && *value != "null") {
        ref.has_byte_offset = true;
        ref.byte_offset = python_int_coerce(*value);
    }
    if ((value = find_field("byte_size")) != nullptr && *value != "null") {
        ref.has_byte_size = true;
        ref.byte_size = python_int_coerce(*value);
    }
    if ((value = find_field("frame_index")) != nullptr && *value != "null") {
        ref.has_frame_index = true;
        ref.frame_index = python_int_coerce(*value);
    }
    return ref;
}

}  // namespace curator
