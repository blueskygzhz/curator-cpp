#ifndef CURATOR_UTILS_WRITER_UTILS_H
#define CURATOR_UTILS_WRITER_UTILS_H

#include <string>

namespace curator {

// Port of nemo_curator/utils/writer_utils.py JsonEncoderCustom.default()'s UUID
// branch: uuid.UUID values serialize as their canonical str(). The port takes
// the UUID text and returns the canonical 8-4-4-4-4 lowercase form (reusing
// parse_python_uuid's uuid.UUID() acceptance rules); invalid text throws
// std::invalid_argument with the uuid module's message. Non-UUID objects fall
// through to json's TypeError upstream ("Object of type {name} is not JSON
// serializable") and are the caller's responsibility.
//
// The write_bytes/write_parquet/write_json/write_csv helpers of the module are
// file I/O and not ported.

std::string json_encoder_custom_uuid(const std::string& text);

}  // namespace curator

#endif  // CURATOR_UTILS_WRITER_UTILS_H
