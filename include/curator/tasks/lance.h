#ifndef CURATOR_TASKS_LANCE_H
#define CURATOR_TASKS_LANCE_H

#include <string>
#include <vector>

namespace curator {

// Port of nemo_curator/tasks/lance.py LanceReadTask.get_deterministic_id():
// the deterministic hash of [path, str(version), *map(str, fragment_ids)].
std::string lance_read_task_deterministic_id(const std::string& path, long long version,
                                             const std::vector<long long>& fragment_ids);

}  // namespace curator

#endif  // CURATOR_TASKS_LANCE_H
