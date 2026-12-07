#ifndef CURATOR_DETAIL_PYTHON_SEMANTICS_H
#define CURATOR_DETAIL_PYTHON_SEMANTICS_H

// Internal Unicode helpers shared across translation units (per_extension CSV parsing,
// python_lower, etc.). Not part of the public API.

#include <string>
#include <vector>

namespace curator {
namespace detail {

bool python_isalpha(unsigned code);
bool python_isprintable(unsigned code);
bool python_case_ignorable(unsigned code);
bool python_cased(unsigned code);
// Py_UNICODE_TODECIMAL: value of a Unicode Nd code point, or -1.
int python_decimal_value(unsigned code);
// int()/float() strip this set: str.isspace() without U+001C..U+001F.
bool is_number_space(unsigned code);
std::vector<unsigned> decode_utf8(const std::string& text);
unsigned lower_code_point(unsigned code);

}  // namespace detail
}  // namespace curator

#endif
