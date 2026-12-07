#ifndef CURATOR_UTILS_COLUMN_UTILS_H
#define CURATOR_UTILS_COLUMN_UTILS_H

#include <string>

namespace curator {

// Port of nemo_curator/utils/column_utils.py resolve_filename_column(): true ->
// "file_name", false -> none (empty string), a string -> itself; anything else
// raises std::invalid_argument with the upstream ValueError message (the value's
// Python repr is supplied by the caller for the error text).
//
// The pyarrow dtype mappers of the same module are not ported: they return
// pandas/pyarrow dtype objects whose behavior is pandas-version dependent.

// `fragment` is the raw JSON fragment for the parameter ("true", "false", or a
// quoted string). Returns the column name; empty string means "no column".
std::string resolve_filename_column(const std::string& fragment,
                                    const std::string& invalid_repr);

}  // namespace curator

#endif  // CURATOR_UTILS_COLUMN_UTILS_H
