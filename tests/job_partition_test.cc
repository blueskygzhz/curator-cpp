// Tests for the curator-ray job partitioner (partitioning.py port): listing, blocksize parsing,
// grouping, error texts and the per-partition safeguard. The expectations were produced by
// tools/curator_ray/partitioning.py on the same tree.

#include "curator/backends/job_partition.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cstdio>
#include <cstdlib>
#include <functional>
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

// Throws the exception's message if `body` throws `Error`; fails the test otherwise.
template <typename Error>
void expect_error(const std::function<void()>& body, const std::string& message) {
    try {
        body();
    } catch (const Error& error) {
        check(std::string(error.what()) == message,
              "wrong error text: got '" + std::string(error.what()) + "', want '" + message + "'");
        return;
    }
    throw std::runtime_error("expected an error: " + message);
}

// "a,b;c" -> {{"a","b"},{"c"}}
std::vector<std::vector<std::string>> parse_groups(const std::string& text) {
    std::vector<std::vector<std::string>> groups;
    std::vector<std::string> current;
    std::string item;
    for (std::size_t i = 0; i <= text.size(); ++i) {
        const char c = i < text.size() ? text[i] : ';';
        if (c == ',' || c == ';') {
            if (!item.empty()) {
                current.push_back(item);
                item.clear();
            }
            if (c == ';') {
                groups.push_back(current);
                current.clear();
            }
        } else {
            item.push_back(c);
        }
    }
    if (groups.size() == 1 && groups[0].empty()) {
        groups.clear();  // "" means no partitions
    }
    return groups;
}

// Creates the tree of tools/curator_ray's reference run under a fresh temp root.
struct Tree {
    std::string root;
    std::vector<std::string> files;
    std::vector<std::string> dirs;

    Tree() {
        char pattern[] = "/tmp/curator-job-partition-XXXXXX";
        if (mkdtemp(pattern) == nullptr) {
            throw std::runtime_error("mkdtemp failed");
        }
        root = pattern;
    }

    void dir(const std::string& rel) {
        check(mkdir((root + "/" + rel).c_str(), 0755) == 0, "mkdir " + rel);
        dirs.push_back(root + "/" + rel);
    }

    void file(const std::string& rel, long long size) {
        const std::string path = root + "/" + rel;
        FILE* handle = std::fopen(path.c_str(), "wb");
        check(handle != nullptr, "create " + rel);
        for (long long i = 0; i < size; ++i) {
            std::fputc('x', handle);
        }
        std::fclose(handle);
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

void build_reference_tree(Tree* tree) {
    tree->dir("a");
    tree->dir("a/b");
    tree->dir("c");
    tree->dir("Up");
    tree->file("a/one.jsonl", 3000);
    tree->file("a/two.json", 3000);
    tree->file("a/b/three.JSONL", 1200);
    tree->file("a/b/four.parquet", 500);
    tree->file("c/five.jsonl", 0);
    tree->file("c/six.txt", 9999);  // not a job file: never listed
    tree->file("c/seven.Json", 4100);
    tree->file("Up/eight.jsonl", 900);
    tree->file("Up/nine.jsonl", 900);
    tree->file("Up/ten.PARQUET", 1);
    tree->file("zz.jsonl", 20);
    tree->file("\xc3\xbc.jsonl", 7777);  // "ü.jsonl": sorts after ASCII names (UTF-8 byte order)
    tree->file("a/b/.hidden.jsonl", 64);
}

// Partitions relative to the tree root, for comparison with the Python output.
std::vector<std::vector<std::string>> relative(const std::vector<std::vector<std::string>>& groups,
                                              const std::string& root) {
    std::vector<std::vector<std::string>> out;
    for (const auto& group : groups) {
        std::vector<std::string> rel;
        for (const auto& path : group) {
            check(path.compare(0, root.size() + 1, root + "/") == 0, "path outside root: " + path);
            rel.push_back(path.substr(root.size() + 1));
        }
        out.push_back(rel);
    }
    return out;
}

void test_grouping_matches_python() {
    Tree tree;
    build_reference_tree(&tree);

    // (label, options, expected partitions as Python printed them: ',' between files, ';' between partitions)
    struct Case {
        const char* label;
        curator::JobPartitionOptions options;
        const char* expected;
    };
    const auto count = [](long long n) {
        curator::JobPartitionOptions o;
        o.has_files_per_partition = true;
        o.files_per_partition = n;
        return o;
    };
    const auto blocks = [](const char* text) {
        curator::JobPartitionOptions o;
        o.has_blocksize = true;
        o.blocksize = text;
        return o;
    };
    const std::vector<Case> cases = {
        {"one per file", {}, "Up/eight.jsonl;Up/nine.jsonl;Up/ten.PARQUET;a/b/.hidden.jsonl;a/b/four.parquet;a/b/three.JSONL;a/one.jsonl;a/two.json;c/five.jsonl;c/seven.Json;zz.jsonl;\xc3\xbc.jsonl"},
        {"fpp 1", count(1), "Up/eight.jsonl;Up/nine.jsonl;Up/ten.PARQUET;a/b/.hidden.jsonl;a/b/four.parquet;a/b/three.JSONL;a/one.jsonl;a/two.json;c/five.jsonl;c/seven.Json;zz.jsonl;\xc3\xbc.jsonl"},
        {"fpp 2", count(2), "Up/eight.jsonl,Up/nine.jsonl;Up/ten.PARQUET,a/b/.hidden.jsonl;a/b/four.parquet,a/b/three.JSONL;a/one.jsonl,a/two.json;c/five.jsonl,c/seven.Json;zz.jsonl,\xc3\xbc.jsonl"},
        {"fpp 3", count(3), "Up/eight.jsonl,Up/nine.jsonl,Up/ten.PARQUET;a/b/.hidden.jsonl,a/b/four.parquet,a/b/three.JSONL;a/one.jsonl,a/two.json,c/five.jsonl;c/seven.Json,zz.jsonl,\xc3\xbc.jsonl"},
        {"fpp 0 is one per file", count(0), "Up/eight.jsonl;Up/nine.jsonl;Up/ten.PARQUET;a/b/.hidden.jsonl;a/b/four.parquet;a/b/three.JSONL;a/one.jsonl;a/two.json;c/five.jsonl;c/seven.Json;zz.jsonl;\xc3\xbc.jsonl"},
        {"fpp -1 gives nothing", count(-1), ""},
        {"fpp 100 is one partition", count(100), "Up/eight.jsonl,Up/nine.jsonl,Up/ten.PARQUET,a/b/.hidden.jsonl,a/b/four.parquet,a/b/three.JSONL,a/one.jsonl,a/two.json,c/five.jsonl,c/seven.Json,zz.jsonl,\xc3\xbc.jsonl"},
        {"blocksize 2KB", blocks("2KB"), "c/five.jsonl,Up/ten.PARQUET,zz.jsonl,a/b/.hidden.jsonl,a/b/four.parquet,Up/eight.jsonl;Up/nine.jsonl;a/b/three.JSONL;a/one.jsonl;a/two.json;c/seven.Json;\xc3\xbc.jsonl"},
        {"blocksize 1KB", blocks("1KB"), "c/five.jsonl,Up/ten.PARQUET,zz.jsonl,a/b/.hidden.jsonl,a/b/four.parquet;Up/eight.jsonl;Up/nine.jsonl;a/b/three.JSONL;a/one.jsonl;a/two.json;c/seven.Json;\xc3\xbc.jsonl"},
        {"blocksize 3000 (bytes)", blocks("3000"), "c/five.jsonl,Up/ten.PARQUET,zz.jsonl,a/b/.hidden.jsonl,a/b/four.parquet,Up/eight.jsonl,Up/nine.jsonl;a/b/three.JSONL;a/one.jsonl;a/two.json;c/seven.Json;\xc3\xbc.jsonl"},
        {"blocksize 1.5KB", blocks("1.5KB"), "c/five.jsonl,Up/ten.PARQUET,zz.jsonl,a/b/.hidden.jsonl,a/b/four.parquet,Up/eight.jsonl;Up/nine.jsonl;a/b/three.JSONL;a/one.jsonl;a/two.json;c/seven.Json;\xc3\xbc.jsonl"},
        {"blocksize 0 packs only empty files", blocks("0"), "c/five.jsonl;Up/ten.PARQUET;zz.jsonl;a/b/.hidden.jsonl;a/b/four.parquet;Up/eight.jsonl;Up/nine.jsonl;a/b/three.JSONL;a/one.jsonl;a/two.json;c/seven.Json;\xc3\xbc.jsonl"},
        {"blocksize empty string is one per file", blocks(""), "Up/eight.jsonl;Up/nine.jsonl;Up/ten.PARQUET;a/b/.hidden.jsonl;a/b/four.parquet;a/b/three.JSONL;a/one.jsonl;a/two.json;c/five.jsonl;c/seven.Json;zz.jsonl;\xc3\xbc.jsonl"},
        {"blocksize 1e3", blocks("1e3"), "c/five.jsonl,Up/ten.PARQUET,zz.jsonl,a/b/.hidden.jsonl,a/b/four.parquet;Up/eight.jsonl;Up/nine.jsonl;a/b/three.JSONL;a/one.jsonl;a/two.json;c/seven.Json;\xc3\xbc.jsonl"},
        {"blocksize ' 2 kb '", blocks(" 2 kb "), "c/five.jsonl,Up/ten.PARQUET,zz.jsonl,a/b/.hidden.jsonl,a/b/four.parquet,Up/eight.jsonl;Up/nine.jsonl;a/b/three.JSONL;a/one.jsonl;a/two.json;c/seven.Json;\xc3\xbc.jsonl"},
        {"blocksize 100KiB", blocks("100KiB"), "c/five.jsonl,Up/ten.PARQUET,zz.jsonl,a/b/.hidden.jsonl,a/b/four.parquet,Up/eight.jsonl,Up/nine.jsonl,a/b/three.JSONL,a/one.jsonl,a/two.json,c/seven.Json,\xc3\xbc.jsonl"},
    };
    for (const auto& test : cases) {
        const auto groups = relative(curator::partition_files(tree.root, test.options, nullptr),
                                     tree.root);
        const auto want = parse_groups(test.expected);
        check(groups == want, std::string("partitions differ for ") + test.label);
    }

    // Both grouping options at once.
    curator::JobPartitionOptions both = blocks("2KB");
    both.has_files_per_partition = true;
    both.files_per_partition = 2;
    expect_error<std::invalid_argument>(
        [&] { curator::partition_files(tree.root, both, nullptr); },
        "Both 'files_per_partition' and 'blocksize' were specified, but only one is allowed");

    // An unparseable blocksize.
    expect_error<std::invalid_argument>(
        [&] { curator::partition_files(tree.root, blocks("abc"), nullptr); },
        "could not convert string to float: 'abc'");

    // No job files: no partitions, even with options set.
    Tree empty;
    check(curator::partition_files(empty.root, count(2), nullptr).empty(), "empty tree must give no partitions");
}

void test_listing_matches_python() {
    Tree tree;
    build_reference_tree(&tree);
    const auto files = curator::list_job_files(tree.root);
    const auto rel = relative({files}, tree.root);
    const std::vector<std::string> want = {
        "Up/eight.jsonl", "Up/nine.jsonl", "Up/ten.PARQUET", "a/b/.hidden.jsonl",
        "a/b/four.parquet", "a/b/three.JSONL", "a/one.jsonl", "a/two.json",
        "c/five.jsonl", "c/seven.Json", "zz.jsonl", "\xc3\xbc.jsonl"};
    check(rel.size() == 1 && rel[0] == want, "listing must be recursive, suffix-filtered and sorted");
    check(curator::list_job_files(tree.root + "/does-not-exist").empty(), "a missing root lists nothing");
}

void test_safeguard_warning() {
    // A sparse 600 MiB file: no disk is used, but its size is what the safeguard counts.
    Tree tree;
    tree.dir("sub");
    tree.file("small.jsonl", 4);
    {
        const std::string huge = tree.root + "/sub/huge.jsonl";
        const int fd = open(huge.c_str(), O_CREAT | O_WRONLY | O_TRUNC, 0644);
        check(fd >= 0, "create huge file");
        check(ftruncate(fd, 600LL * 1024 * 1024) == 0, "truncate huge file");
        close(fd);
        tree.files.push_back(huge);
    }
    std::vector<std::string> warnings;
    const auto groups = curator::partition_files(tree.root, curator::JobPartitionOptions(), &warnings);
    check(groups.size() == 2, "one file per partition expected");
    check(warnings.size() == 1, "one oversized partition expected");
    check(warnings[0] == "curator_ray: file group exceeded the 536870912-byte per-partition safeguard (" +
                             std::to_string(600LL * 1024 * 1024) + " bytes): ['" + tree.root +
                             "/sub/huge.jsonl']",
          "safeguard text differs: " + warnings[0]);

    curator::JobPartitionOptions one_gb;
    one_gb.has_blocksize = true;
    one_gb.blocksize = "1GB";
    warnings.clear();
    curator::partition_files(tree.root, one_gb, &warnings);
    check(warnings.size() == 1, "the packed partition must be reported");
    check(warnings[0] == "curator_ray: file group exceeded the 536870912-byte per-partition safeguard (" +
                             std::to_string(600LL * 1024 * 1024 + 4) + " bytes): ['" + tree.root +
                             "/small.jsonl', '" + tree.root + "/sub/huge.jsonl']",
          "packed safeguard text differs: " + warnings[0]);
}

void test_parse_bytes_matches_python() {
    using curator::parse_partition_blocksize;
    const std::map<std::string, long long> values = {
        {"512MB", 512LL * 1024 * 1024}, {"128MiB", 128LL * 1024 * 1024},
        {"1024", 1024},                 {"1.5GB", 1610612736LL},
        {"1.5kib", 1536},               {"1_000", 1000},
        {"7b", 7},                      {"12gb", 12LL * 1024 * 1024 * 1024},
        {"3KB", 3072},                  {"1e6", 1000000},
        {"-5kb", -5120},                {"0.5MiB", 524288},
        {" 300 kb ", 307200},           {"1000000000", 1000000000},
        {"2MB", 2LL * 1024 * 1024},
    };
    for (const auto& entry : values) {
        check(parse_partition_blocksize(entry.first) == entry.second,
              "parse of " + entry.first + " differs");
    }
    expect_error<std::invalid_argument>([] { parse_partition_blocksize("1,000"); },
                                        "could not convert string to float: '1,000'");
    expect_error<std::invalid_argument>([] { parse_partition_blocksize(""); },
                                        "could not convert string to float: ''");
    expect_error<std::invalid_argument>([] { parse_partition_blocksize("mb"); },
                                        "could not convert string to float: ''");
    expect_error<std::invalid_argument>([] { parse_partition_blocksize("1.5xyz"); },
                                        "could not convert string to float: '1.5xyz'");
    expect_error<std::invalid_argument>([] { parse_partition_blocksize("1__0"); },
                                        "could not convert string to float: '1__0'");
    expect_error<std::invalid_argument>([] { parse_partition_blocksize("nan"); },
                                        "cannot convert float NaN to integer");
    expect_error<std::overflow_error>([] { parse_partition_blocksize("inf"); },
                                      "cannot convert float infinity to integer");
}

}  // namespace

int main() {
    try {
        test_listing_matches_python();
        test_grouping_matches_python();
        test_safeguard_warning();
        test_parse_bytes_matches_python();
    } catch (const std::exception& error) {
        std::cerr << "job partition test failed: " << error.what() << '\n';
        return 1;
    }
    std::cout << "job partition tests passed\n";
    return 0;
}
