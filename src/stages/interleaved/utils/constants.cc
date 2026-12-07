#include "curator/stages/interleaved/utils/constants.h"

#include <vector>

namespace curator {
namespace {
const std::vector<std::string> default_webdataset_extensions_data = {".tar", ".tar.gz", ".tgz"};
const std::vector<std::string> default_json_extensions_data = {".json"};
const std::vector<std::string> default_image_extensions_data = {".jpg", ".jpeg", ".png", ".tif", ".tiff", ".webp", ".bmp", ".gif"};
}  // namespace

const std::vector<std::string>& default_webdataset_extensions() {
    return default_webdataset_extensions_data;
}

const std::vector<std::string>& default_json_extensions() {
    return default_json_extensions_data;
}

const std::vector<std::string>& default_image_extensions() {
    return default_image_extensions_data;
}

}  // namespace curator
