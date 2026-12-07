// CPython 3.10.16 Unicode semantics used across the port: str.isspace(), UTF-8 codec helpers
// and str.lower() with the Final_Sigma context rule. Tables live in
// src/detail/python_semantics_data.h (Unicode 13.0.0).

#include "curator/python_semantics.h"

#include "detail/python_semantics.h"
#include "detail/python_semantics_data.h"

#include <algorithm>
#include <climits>
#include <stdexcept>

namespace curator {

bool parse_python_int(const char* text, long long* out) {
    const std::string input(text);
    std::size_t i = 0;
    const auto peek = [&]() -> unsigned {
        if (i >= input.size()) {
            return 0;
        }
        std::size_t j = i;
        return next_utf8_code_point(input, j);
    };
    const auto take = [&]() -> unsigned {
        return i >= input.size() ? 0u : next_utf8_code_point(input, i);
    };
    // Python int() strips Unicode whitespace and accepts Unicode decimal digits.
    while (i < input.size() && is_python_whitespace(peek())) {
        take();
    }
    bool negative = false;
    if (peek() == '+' || peek() == '-') {
        negative = (peek() == '-');
        take();
    }
    if (detail::python_decimal_value(peek()) < 0) {
        return false;
    }
    const unsigned long long limit = static_cast<unsigned long long>(LLONG_MAX) + (negative ? 1ULL : 0ULL);
    unsigned long long value = 0;
    bool prev_digit = true;  // the first code point is a digit (checked above)
    for (; i < input.size();) {
        const unsigned cp = take();
        const int digit = detail::python_decimal_value(cp);
        if (digit >= 0) {
            const unsigned u = static_cast<unsigned>(digit);
            if (value > (limit - u) / 10ULL) {
                return false;  // beyond long long; Python ints are arbitrary precision
            }
            value = value * 10ULL + u;
            prev_digit = true;
        } else if (cp == '_') {
            if (!prev_digit) {
                return false;
            }
            prev_digit = false;
        } else {
            break;
        }
    }
    if (!prev_digit) {  // trailing underscore
        return false;
    }
    while (i < input.size() && is_python_whitespace(peek())) {
        take();
    }
    if (i != input.size()) {
        return false;
    }
    if (negative) {
        *out = value == static_cast<unsigned long long>(LLONG_MAX) + 1ULL
                   ? LLONG_MIN
                   : -static_cast<long long>(value);
    } else {
        *out = static_cast<long long>(value);
    }
    return true;
}

bool is_python_whitespace(unsigned code_point) {
    return (code_point >= 0x09 && code_point <= 0x0d) || (code_point >= 0x1c && code_point <= 0x20) ||
           code_point == 0x85 || code_point == 0xa0 || code_point == 0x1680 ||
           (code_point >= 0x2000 && code_point <= 0x200a) || code_point == 0x2028 || code_point == 0x2029 ||
           code_point == 0x202f || code_point == 0x205f || code_point == 0x3000;
}

namespace {

unsigned next_code_point(const std::string& text, std::size_t& i) {
    const auto first = static_cast<unsigned char>(text[i++]);
    if (first < 0x80) {
        return first;
    }
    unsigned code;
    unsigned count;
    unsigned minimum;
    if (first >= 0xc2 && first <= 0xdf) {
        code = first & 0x1f;
        count = 1;
        minimum = 0x80;
    } else if (first >= 0xe0 && first <= 0xef) {
        code = first & 0x0f;
        count = 2;
        minimum = 0x800;
    } else if (first >= 0xf0 && first <= 0xf4) {
        code = first & 0x07;
        count = 3;
        minimum = 0x10000;
    } else {
        throw std::invalid_argument("document text is not valid UTF-8");
    }
    if (count > text.size() - i) {
        throw std::invalid_argument("document text is not valid UTF-8");
    }
    while (count-- > 0) {
        const auto c = static_cast<unsigned char>(text[i++]);
        if ((c & 0xc0) != 0x80) {
            throw std::invalid_argument("document text is not valid UTF-8");
        }
        code = (code << 6) | (c & 0x3f);
    }
    if (code < minimum || code > 0x10ffff || (code >= 0xd800 && code <= 0xdfff)) {
        throw std::invalid_argument("document text is not valid UTF-8");
    }
    return code;
}

}  // namespace

unsigned next_utf8_code_point(const std::string& text, std::size_t& i) { return next_code_point(text, i); }

void append_utf8_code_point(std::string& out, unsigned code_point) {
    if (code_point < 0x80) {
        out.push_back(static_cast<char>(code_point));
        return;
    }
    if (code_point < 0x800) {
        out.push_back(static_cast<char>(0xc0 | (code_point >> 6)));
    } else if (code_point < 0x10000) {
        out.push_back(static_cast<char>(0xe0 | (code_point >> 12)));
        out.push_back(static_cast<char>(0x80 | ((code_point >> 6) & 0x3f)));
    } else {
        out.push_back(static_cast<char>(0xf0 | (code_point >> 18)));
        out.push_back(static_cast<char>(0x80 | ((code_point >> 12) & 0x3f)));
        out.push_back(static_cast<char>(0x80 | ((code_point >> 6) & 0x3f)));
    }
    out.push_back(static_cast<char>(0x80 | (code_point & 0x3f)));
}

namespace detail {

template <std::size_t N>
bool in_ranges(const unsigned (&table)[N], unsigned code) {
    return (std::upper_bound(table, table + N, code) - table) % 2 != 0;
}

bool python_isalpha(unsigned code) { return in_ranges(detail::python_isalpha_boundaries, code); }
bool python_isprintable(unsigned code) { return in_ranges(detail::python_isprintable_boundaries, code); }
bool python_case_ignorable(unsigned code) { return in_ranges(detail::python_case_ignorable_boundaries, code); }
bool python_cased(unsigned code) { return in_ranges(detail::python_cased_boundaries, code); }

int python_decimal_value(unsigned code) {
    const unsigned* first = detail::python_decimal_digit_starts;
    const unsigned* last = first + sizeof(detail::python_decimal_digit_starts) / sizeof(*first);
    const unsigned* it = std::upper_bound(first, last, code);
    if (it == first) {
        return -1;
    }
    const unsigned start = *(it - 1);
    return code - start < 10u ? static_cast<int>(code - start) : -1;
}

bool is_number_space(unsigned code) {
    return is_python_whitespace(code) && !(code >= 0x1c && code <= 0x1f);
}

std::vector<unsigned> decode_utf8(const std::string& text) {
    std::vector<unsigned> codes;
    codes.reserve(text.size());
    try {
        for (std::size_t i = 0; i < text.size();) {
            codes.push_back(next_code_point(text, i));
        }
    } catch (const std::invalid_argument&) {
        throw std::runtime_error("UnicodeDecodeError: 'utf-8' codec can't decode input");
    }
    return codes;
}

unsigned lower_code_point(unsigned code) {
    const detail::LowerPair* first = detail::python_lower_pairs;
    const detail::LowerPair* last = first + sizeof(detail::python_lower_pairs) / sizeof(*first);
    const detail::LowerPair* it = std::lower_bound(
        first, last, code, [](const detail::LowerPair& pair, unsigned value) { return pair.code < value; });
    return (it != last && it->code == code) ? it->lower : code;
}

}  // namespace detail

int python_decimal_value(unsigned code) {
    return detail::python_decimal_value(code);
}

std::string python_lower(const std::string& text) {
    const std::vector<unsigned> codes = detail::decode_utf8(text);
    std::string out;
    out.reserve(text.size());
    for (std::size_t i = 0; i < codes.size(); ++i) {
        const unsigned code = codes[i];
        if (code == 0x3a3) {
            bool final_sigma = false;
            std::size_t j = i;
            while (j > 0) {
                --j;
                if (!detail::python_case_ignorable(codes[j])) {
                    final_sigma = detail::python_cased(codes[j]);
                    break;
                }
            }
            if (final_sigma) {
                std::size_t k = i + 1;
                while (k < codes.size() && detail::python_case_ignorable(codes[k])) {
                    ++k;
                }
                final_sigma = k == codes.size() || !detail::python_cased(codes[k]);
            }
            append_utf8_code_point(out, final_sigma ? 0x3c2u : 0x3c3u);
        } else if (code == detail::python_lower_multi_code) {
            for (unsigned part : detail::python_lower_multi_result) {
                append_utf8_code_point(out, part);
            }
        } else {
            append_utf8_code_point(out, detail::lower_code_point(code));
        }
    }
    return out;
}

}  // namespace curator
