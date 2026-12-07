#include "curator/utils/writer_utils.h"

#include <stdexcept>

#include "curator/third_party/cosmos_xenna/pipelines/private/resources.h"

namespace curator {

std::string json_encoder_custom_uuid(const std::string& text) {
    const cosmos_xenna::pipelines::private_::Uuid uuid =
        cosmos_xenna::pipelines::private_::parse_python_uuid(text);
    if (!uuid.valid) {
        throw std::invalid_argument("badly formed hexadecimal UUID string");
    }
    return uuid.canonical;
}

}  // namespace curator
