#ifndef CURATOR_UTILS_FILE_UTILS_H
#define CURATOR_UTILS_FILE_UTILS_H

#include <string>
#include <utility>
#include <vector>

namespace curator {

// FILETYPE_TO_DEFAULT_EXTENSIONS lookup; throws std::invalid_argument("Unsupported filetype: X").
std::vector<std::string> get_default_file_extensions(const std::string& input_filetype);

// Keeps files ending with any of the extensions; a leading dot is added when missing.
// Upstream matches with str.endswith(tuple), i.e. on the full path string.
std::vector<std::string> filter_files_by_extension(const std::vector<std::string>& files,
                                                   std::vector<std::string> keep_extensions);

// fsspec split_protocol subset: [a-zA-Z0-9+.-]+ "://" prefix; returns (protocol-or-empty, rest).
std::pair<std::string, std::string> split_protocol(const std::string& path);

// infer_dataset_name_from_path; directory = upstream path_kind="directory".
std::string infer_dataset_name_from_path(const std::string& path, bool directory);

// dask.utils.parse_bytes port (parse_bytes_string_to_int). Throws std::invalid_argument with
// the upstream message when the number or unit cannot be interpreted.
long long parse_bytes_string_to_int(const std::string& size);
long long parse_bytes_string_to_int(double size);

}  // namespace curator

#endif
