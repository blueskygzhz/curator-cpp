// Tests for the Ray working_dir packager (packaging.py port): the package URI must equal the one
// Ray computes for the same tree, and the archive must list the same entries with the same
// CRCs, sizes and Unix modes that Python's zipfile writes.

#include "curator/backends/ray_package.h"

#include <sys/stat.h>
#include <unistd.h>

#include <cstdint>
#include <cstdio>
#include <iostream>
#include <map>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

void check(bool passed, const std::string& message) {
    if (!passed) {
        throw std::runtime_error(message);
    }
}

std::uint32_t le16(const std::string& bytes, std::size_t at) {
    return static_cast<std::uint32_t>(static_cast<unsigned char>(bytes[at])) |
           (static_cast<std::uint32_t>(static_cast<unsigned char>(bytes[at + 1])) << 8);
}

std::uint32_t le32(const std::string& bytes, std::size_t at) {
    return le16(bytes, at) | (le16(bytes, at + 2) << 16);
}

struct ZipEntry {
    std::uint32_t crc;
    std::uint32_t size;
    std::uint32_t mode;
    std::uint32_t local_offset;
};

// Reads the central directory of a stored zip without comment.
std::map<std::string, ZipEntry> read_zip(const std::string& archive) {
    check(archive.size() >= 22, "archive too short");
    const std::size_t eocd = archive.size() - 22;
    check(le32(archive, eocd) == 0x06054b50u, "end of central directory missing");
    const std::uint32_t count = le16(archive, eocd + 10);
    std::size_t at = le32(archive, eocd + 16);
    std::map<std::string, ZipEntry> entries;
    for (std::uint32_t i = 0; i < count; ++i) {
        check(le32(archive, at) == 0x02014b50u, "bad central directory header");
        ZipEntry entry{};
        entry.crc = le32(archive, at + 16);
        entry.size = le32(archive, at + 24);
        const std::uint32_t name_length = le16(archive, at + 28);
        entry.mode = le32(archive, at + 38) >> 16;
        entry.local_offset = le32(archive, at + 42);
        check(le32(archive, entry.local_offset) == 0x04034b50u, "bad local file header");
        const std::string name = archive.substr(at + 46, name_length);
        entries[name] = entry;
        at += 46 + name_length;
    }
    return entries;
}

struct Tree {
    std::string root;
    std::vector<std::string> files;
    std::vector<std::string> dirs;

    Tree() {
        char pattern[] = "/tmp/curator-ray-package-XXXXXX";
        if (mkdtemp(pattern) == nullptr) {
            throw std::runtime_error("mkdtemp failed");
        }
        root = pattern;
    }

    void dir(const std::string& rel) {
        check(mkdir((root + "/" + rel).c_str(), 0755) == 0, "mkdir " + rel);
        dirs.push_back(root + "/" + rel);
    }

    void file(const std::string& rel, const std::string& content, mode_t mode = 0644) {
        const std::string path = root + "/" + rel;
        FILE* handle = std::fopen(path.c_str(), "wb");
        check(handle != nullptr, "create " + rel);
        std::fwrite(content.data(), 1, content.size(), handle);
        std::fclose(handle);
        chmod(path.c_str(), mode);
        files.push_back(path);
    }

    ~Tree() {
        for (const auto& path : files) {
            unlink(path.c_str());
        }
        for (auto it = dirs.rbegin(); it != dirs.rend(); ++it) {
            rmdir(it->c_str());
        }
        rmdir(root.c_str());
    }
};

void test_uri_shape_and_determinism() {
    // The name is "gcs://_ray_pkg_" + 16 hex digits + ".zip", the same on every run.
    Tree tree;
    tree.file("a.txt", "abc");
    const std::string first = curator::ray_package_uri_for_directory(tree.root);
    check(first.compare(0, 15, "gcs://_ray_pkg_") == 0 && first.size() == 15 + 16 + 4 &&
              first.compare(first.size() - 4, 4, ".zip") == 0,
          "URI must be gcs://_ray_pkg_<16 hex>.zip, got " + first);
    check(first == curator::ray_package_uri_for_directory(tree.root), "URI must be deterministic");
}

void test_matches_ray_packaging() {
    Tree tree;
    tree.dir("bin");
    tree.dir("lib");
    tree.dir("lib/deep");
    tree.dir("empty_dir");
    tree.dir("d1");
    tree.dir("d1/d2");
    std::string tool;
    for (int i = 0; i < 3000; ++i) {
        tool.push_back(static_cast<char>((i * 7 + 3) % 256));
    }
    tree.file("bin/tool", tool, 0755);
    tree.file("lib/libx.so", "x");
    tree.file("lib/deep/n.txt", "nested\n");
    tree.file("d1/d2/empty.jsonl", "");
    tree.file("a.txt", "hello\n");
    tree.file("\xc3\xbc.txt", "\xc3\xbc" "n" "\xc3\xaf" "code");  // "ü.txt": "ünïcode", as in the Python run

    // Python: get_uri_for_directory(tree, include_gitignore=False) on the same tree.
    check(curator::ray_package_uri_for_directory(tree.root) == "gcs://_ray_pkg_5c906eb0bccbc27a.zip",
          "package name differs from Ray's get_uri_for_directory");

    // Python: create_package(tree, ..., include_parent_dir=False) entries.
    const std::map<std::string, ZipEntry> entries = read_zip(curator::ray_package_zip(tree.root));
    const std::map<std::string, std::pair<std::uint32_t, std::uint32_t>> want = {
        {"bin/tool", {0x57081df1u, 3000}},
        {"lib/deep/n.txt", {0xebab958du, 7}},
        {"lib/libx.so", {0x8cdc1683u, 1}},
        {"empty_dir/", {0u, 0}},
        {"d1/d2/empty.jsonl", {0u, 0}},
        {"a.txt", {0x363a3020u, 6}},
        {"\xc3\xbc.txt", {0x0ec954aau, 9}},
    };
    check(entries.size() == want.size(), "zip must hold exactly the files and empty directories");
    for (const auto& expected : want) {
        const auto found = entries.find(expected.first);
        check(found != entries.end(), "missing zip entry " + expected.first);
        check(found->second.crc == expected.second.first, "CRC differs for " + expected.first);
        check(found->second.size == expected.second.second, "size differs for " + expected.first);
    }
    check(entries.at("bin/tool").mode == 0100755, "executable mode must be kept");
    check(entries.at("a.txt").mode == 0100644, "file mode must be kept");
    check(entries.at("empty_dir/").mode == 040755, "directory entries carry the directory mode");
}

}  // namespace

int main() {
    try {
        test_uri_shape_and_determinism();
        test_matches_ray_packaging();
    } catch (const std::exception& error) {
        std::cerr << "ray package test failed: " << error.what() << '\n';
        return 1;
    }
    std::cout << "ray package tests passed\n";
    return 0;
}
