#include "curator/stages/interleaved/utils/validation_utils.h"

#include <algorithm>
#include <set>
#include <stdexcept>

#include "curator/stages/detail/fragments.h"

namespace curator {

namespace {

// A non-empty JSON object fragment, as upstream's isinstance(x, dict) and truthiness.
bool is_nonempty_object(const std::string& fragment) {
    return detail::fragment_is_object(fragment) && fragment != "{}";
}

JsonMap decode_options(const JsonMap* container, const char* key) {
    JsonMap result;
    if (container == nullptr) {
        return result;
    }
    const auto it = container->find(key);
    if (it != container->end() && is_nonempty_object(it->second)) {
        result = decode_json_object(it->second);
    }
    return result;
}

}  // namespace

JsonMap resolve_storage_options(const JsonMap* task_metadata, const JsonMap* io_kwargs) {
    JsonMap result = decode_options(task_metadata, "source_storage_options");
    if (!result.empty()) {
        return result;
    }
    result = decode_options(io_kwargs, "storage_options");
    return result;
}

JsonMap validate_and_project_source_fields(const JsonMap& sample,
                                           const std::vector<std::string>* fields,
                                           const std::vector<std::string>& excluded_fields) {
    const std::set<std::string> excluded(excluded_fields.begin(), excluded_fields.end());
    std::vector<std::string> selected;
    if (fields == nullptr) {
        for (const auto& entry : sample) {
            if (!excluded.count(entry.first)) {
                selected.push_back(entry.first);
            }
        }
    } else {
        selected = *fields;
    }
    if (fields != nullptr) {
        std::vector<std::string> reserved;
        for (const auto& field : selected) {
            if (excluded.count(field)) {
                reserved.push_back(field);
            }
        }
        std::sort(reserved.begin(), reserved.end());
        if (!reserved.empty()) {
            throw std::invalid_argument("fields contains reserved keys: " +
                                        detail::py_repr_string_list(reserved));
        }
    }
    // Upstream logs a warning for missing fields and fills them with None.
    JsonMap result;
    for (const auto& field : selected) {
        const auto it = sample.find(field);
        if (it == sample.end()) {
            result[field] = "null";
        } else if (detail::fragment_is_object(it->second) ||
                   detail::fragment_is_array(it->second)) {
            // json.dumps returns a string; store the dump as a quoted JSON fragment.
            result[field] = detail::py_json_quote(detail::python_json_dumps(it->second));
        } else {
            result[field] = it->second;
        }
    }
    return result;
}

}  // namespace curator
