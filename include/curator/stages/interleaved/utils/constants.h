#ifndef CURATOR_STAGES_INTERLEAVED_UTILS_CONSTANTS_H
#define CURATOR_STAGES_INTERLEAVED_UTILS_CONSTANTS_H

#include <string>
#include <vector>

namespace curator {

// Port of nemo_curator/stages/interleaved/utils/constants.py: default file
// extension tuples for interleaved IO. Tuple order is preserved.

const std::vector<std::string>& default_webdataset_extensions();  // (".tar", ".tar.gz", ".tgz")
const std::vector<std::string>& default_json_extensions();        // (".json",)
const std::vector<std::string>& default_image_extensions();       // jpg/jpeg/png/tif/tiff/webp/bmp/gif

}  // namespace curator

#endif  // CURATOR_STAGES_INTERLEAVED_UTILS_CONSTANTS_H
