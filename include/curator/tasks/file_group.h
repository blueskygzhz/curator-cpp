#ifndef CURATOR_TASKS_FILE_GROUP_H
#define CURATOR_TASKS_FILE_GROUP_H

#include <string>
#include <vector>

namespace curator {

// Port of nemo_curator/tasks/file_group.py FileGroupTask.get_deterministic_id():
// the deterministic hash of the sorted file paths. (get_deterministic_hash sorts
// internally, so the explicit upstream sorted() is a no-op here.)
std::string file_group_deterministic_id(std::vector<std::string> paths);

}  // namespace curator

#endif  // CURATOR_TASKS_FILE_GROUP_H
