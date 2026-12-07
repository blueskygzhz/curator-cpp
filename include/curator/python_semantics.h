#ifndef CURATOR_PYTHON_SEMANTICS_H
#define CURATOR_PYTHON_SEMANTICS_H

#include <string>

namespace curator {

// Replicates Python int(str) for base 10: surrounding whitespace, an optional sign, and PEP 515
// single underscores between digits. Values outside the long long range are rejected (Python ints
// are arbitrary precision; that case is not representable here).
bool parse_python_int(const char* text, long long* out);
// Python str.isspace() semantics for a single code point, used by re \s and str.strip().
bool is_python_whitespace(unsigned code_point);
// Python Unicode decimal value for a code point (Nd category): 0-9 for decimal
// digits, -1 otherwise. Used by int()/Nd-aware parsers.
int python_decimal_value(unsigned code_point);
// Python str.lower(), including the Final_Sigma context rule for U+03A3.
std::string python_lower(const std::string& text);

namespace detail {
// Python str.isprintable() for a single code point (Unicode 13.0.0 categories:
// not "Other"/"Separator" except U+0020). Definition lives with the other detail
// Unicode helpers in src/python_semantics.cc.
bool python_isprintable(unsigned code_point);
}  // namespace detail
// Decodes one UTF-8 code point starting at i and advances i; throws on invalid input.
unsigned next_utf8_code_point(const std::string& text, std::size_t& i);
void append_utf8_code_point(std::string& out, unsigned code_point);

}  // namespace curator

#endif
