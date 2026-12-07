#include "curator/tasks/file_group.h"

#include "curator/utils/hash_utils.h"

namespace curator {

std::string file_group_deterministic_id(std::vector<std::string> paths) {
    return get_deterministic_hash(std::move(paths));
}

}  // namespace curator
