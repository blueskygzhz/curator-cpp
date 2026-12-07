#include "curator/tasks/lance.h"

#include "curator/utils/hash_utils.h"

namespace curator {

std::string lance_read_task_deterministic_id(const std::string& path, long long version,
                                             const std::vector<long long>& fragment_ids) {
    std::vector<std::string> parts;
    parts.push_back(path);
    parts.push_back(std::to_string(version));
    for (const long long id : fragment_ids) {
        parts.push_back(std::to_string(id));
    }
    return get_deterministic_hash(std::move(parts));
}

}  // namespace curator
