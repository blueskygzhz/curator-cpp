#ifndef CURATOR_TASKS_DOCUMENT_H
#define CURATOR_TASKS_DOCUMENT_H

#include <map>
#include <string>
#include <vector>

namespace curator {

// Analog of upstream tasks/document.py DocumentBatch: records of JSON fragments with a column
// list, used as the unit of data flowing through stages and the JSONL io layer.
struct DocumentBatch {
    using Record = std::map<std::string, std::string>;
    std::vector<std::string> columns;
    std::vector<Record> records;  // Values are valid JSON fragments; absent entries represent nulls.
};

}  // namespace curator

#endif
