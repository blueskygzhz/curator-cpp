#ifndef CURATOR_BACKENDS_RAY_PACKAGE_H
#define CURATOR_BACKENDS_RAY_PACKAGE_H

// Ray working_dir packages for curator-ray's upload mode: a C++ port of the parts of
// ray/_private/runtime_env/packaging.py that a job submission needs (get_uri_for_directory
// and create_package with include_gitignore=False, include_parent_dir=False).

#include <string>

namespace curator {

// get_uri_for_directory(directory, include_gitignore=False): "gcs://_ray_pkg_<16 hex>.zip".
// The name is a function of the relative paths and file contents only, so it matches the URI
// Ray's own tooling computes for the same directory. Throws std::runtime_error when the
// directory cannot be read, or when it holds a .rayignore file (not ported).
std::string ray_package_uri_for_directory(const std::string& directory);

// create_package(directory): the archive Ray would upload for the directory, as a zip with
// stored (uncompressed) entries: files, and empty directories with a trailing '/'. Unix mode
// bits are kept in the entries, as Python's zipfile records them. Throws std::runtime_error
// for archives that would need zip64 (4 GiB or more).
std::string ray_package_zip(const std::string& directory);

}  // namespace curator

#endif
