#include "curator/utils/column_utils.h"

#include <stdexcept>

#include "curator/stages/detail/fragments.h"

namespace curator {

std::string resolve_filename_column(const std::string& fragment,
                                    const std::string& invalid_repr) {
    if (fragment == "true") {
        return "file_name";
    }
    if (fragment == "false") {
        return "";
    }
    if (detail::fragment_is_string(fragment)) {
        return decode_json_string(fragment);
    }
    throw std::invalid_argument("Invalid value for add_filename_column: " + invalid_repr);
}

}  // namespace curator
