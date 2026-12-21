#include "curator/utils/split_large_files.h"

#include "curator/utils/checkpoint.h"

#include <cstring>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

namespace curator {
namespace {

// posixpath.basename(path.rstrip("/")) and posixpath.splitext(name).
void basename_and_ext(const std::string& input_file, std::string* root, std::string* ext) {
    std::string path = input_file;
    while (path.size() > 1 && path[path.size() - 1] == '/') {
        path.erase(path.size() - 1);
    }
    const std::size_t slash = path.find_last_of('/');
    const std::string name = slash == std::string::npos ? path : path.substr(slash + 1);
    // splitext skips leading dots: ".hidden" and "..x" have no extension.
    std::size_t start = 0;
    while (start < name.size() && name[start] == '.') {
        ++start;
    }
    const std::size_t dot = name.find_last_of('.');
    if (dot == std::string::npos || dot < start) {
        *root = name;
        ext->clear();
        return;
    }
    *root = name.substr(0, dot);
    *ext = name.substr(dot);
}

std::string join_out_path(const std::string& output_path, const std::string& filename) {
    std::string root = output_path;
    while (root.size() > 1 && root[root.size() - 1] == '/') {
        root.erase(root.size() - 1);
    }
    return root + "/" + filename;
}

void flush_chunk(const std::vector<std::string>& lines, const std::string& output_file) {
    std::ofstream out(output_file.c_str(), std::ios::binary | std::ios::trunc);
    if (!out) {
        throw std::runtime_error("cannot open output shard: " + output_file);
    }
    for (const std::string& line : lines) {
        out.write(line.data(), static_cast<std::streamsize>(line.size()));
    }
    out.flush();
    if (!out) {
        throw std::runtime_error("cannot write output shard: " + output_file);
    }
}

}  // namespace

void split_jsonl_file_by_size(const std::string& input_file, const std::string& output_path,
                              double target_size_mb) {
    std::string root;
    std::string ext;
    basename_and_ext(input_file, &root, &ext);
    if (ext.empty()) {
        ext = ".jsonl";
    }
    const std::string outfile_prefix = root;

    make_directories(output_path);
    const double target_size_bytes = target_size_mb * 1024 * 1024;

    std::ifstream in(input_file.c_str(), std::ios::binary);
    if (!in) {
        throw std::runtime_error("cannot read input file: " + input_file);
    }

    std::size_t file_idx = 0;
    std::vector<std::string> chunk_lines;
    double chunk_bytes = 0;
    const auto shard_path = [&](std::size_t index) {
        return join_out_path(output_path, outfile_prefix + "_" + std::to_string(index) + ext);
    };

    // std::getline with '\n' yields the same lines as iterating a binary Python file. The line
    // keeps its '\n' unless it is the last line of a file without one (eof reached before a '\n').
    std::string line;
    while (std::getline(in, line)) {
        if (!in.eof()) {
            line.push_back('\n');
        }
        const double line_len = static_cast<double>(line.size());
        if (line_len > target_size_bytes) {
            if (!chunk_lines.empty()) {
                flush_chunk(chunk_lines, shard_path(file_idx));
                chunk_lines.clear();
                chunk_bytes = 0;
                file_idx += 1;
            }
            flush_chunk(std::vector<std::string>(1, line), shard_path(file_idx));
            std::cerr << "Single line (" << line.size() << " bytes) exceeds target (" << target_size_bytes
                      << " bytes); wrote as its own shard: " << shard_path(file_idx) << "\n";
            file_idx += 1;
            continue;
        }

        if (chunk_bytes + line_len > target_size_bytes && !chunk_lines.empty()) {
            flush_chunk(chunk_lines, shard_path(file_idx));
            chunk_lines.clear();
            chunk_bytes = 0;
            file_idx += 1;
        }

        chunk_lines.push_back(line);
        chunk_bytes += line_len;
    }
    if (in.bad()) {
        throw std::runtime_error("failed to read input file: " + input_file);
    }

    if (!chunk_lines.empty()) {
        flush_chunk(chunk_lines, shard_path(file_idx));
    }
}

}  // namespace curator
