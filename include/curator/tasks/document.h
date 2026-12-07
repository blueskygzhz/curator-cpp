#ifndef CURATOR_TASKS_DOCUMENT_H
#define CURATOR_TASKS_DOCUMENT_H

#include <string>
#include <vector>

#include "curator/ordered_map.h"

namespace curator {

// Analog of upstream tasks/document.py DocumentBatch: records of JSON fragments with a column
// list, used as the unit of data flowing through stages and the JSONL io layer. The record
// map preserves JSON insertion order (Python dict semantics) so dict reprs and error messages
// match upstream.
struct DocumentBatch {
    using Record = OrderedMap;
    std::vector<std::string> columns;
    std::vector<Record> records;  // Values are valid JSON fragments; absent entries represent nulls.
};

}  // namespace curator

#endif
