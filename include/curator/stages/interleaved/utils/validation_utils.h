#ifndef CURATOR_STAGES_INTERLEAVED_UTILS_VALIDATION_UTILS_H
#define CURATOR_STAGES_INTERLEAVED_UTILS_VALIDATION_UTILS_H

#include <string>
#include <vector>

#include "curator/backends/utils.h"

namespace curator {

// Port of nemo_curator/stages/interleaved/utils/validation_utils.py.

// resolve_storage_options: upstream reads task._metadata.get("source_storage_options")
// when a task is present; a non-empty dict wins, otherwise io_kwargs["storage_options"]
// is used when it is a dict, else {}. Both inputs are the port's raw-fragment maps
// (pass nullptr when upstream would pass None).
JsonMap resolve_storage_options(const JsonMap* task_metadata, const JsonMap* io_kwargs);

// validate_and_project_source_fields: selects `fields` (or all sample keys minus
// `excluded_fields` when fields is nullptr), rejects reserved keys with the upstream
// ValueError message ("fields contains reserved keys: [...]"), warns and fills None
// for missing fields, and re-dumps dict/list values as json.dumps(value,
// ensure_ascii=False). The result maps field names to raw fragments.
JsonMap validate_and_project_source_fields(const JsonMap& sample,
                                           const std::vector<std::string>* fields,
                                           const std::vector<std::string>& excluded_fields);

}  // namespace curator

#endif  // CURATOR_STAGES_INTERLEAVED_UTILS_VALIDATION_UTILS_H
