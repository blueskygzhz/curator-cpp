// Tests for the Ray backend's file partitioning (upstream FilePartitioningStage
// semantics: --files-per-partition / --blocksize).

#include "curator/backends/partition.h"

#include <sys/stat.h>
#include <unistd.h>

#include <cstdio>
#include <fstream>
#include <functional>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

void check(bool passed, const std::string& message) {
    if (!passed) {
        throw std::runtime_error(message);
    }
}

bool throws_invalid_argument(const std::function<void()>& body) {
    try {
        body();
    } catch (const std::invalid_argument&) {
        return true;
    }
    return false;
}

void check_by_count() {
    using curator::partition_files_by_count;
    const std::vector<std::string> files = {"a", "b", "c", "d", "e"};

    const auto pairs = partition_files_by_count(files, 2);
    check(pairs.size() == 3, "5 files by 2 must give 3 partitions");
    check(pairs[0].size() == 2 && pairs[1].size() == 2 && pairs[2].size() == 1,
          "chunks must be 2/2/1");
    check(pairs[0][0] == "a" && pairs[1][1] == "d" && pairs[2][0] == "e",
          "file order must be preserved");

    const auto single = partition_files_by_count(files, 1);
    check(single.size() == files.size(), "by 1 must give one partition per file");

    const auto all = partition_files_by_count(files, files.size());
    check(all.size() == 1 && all[0] == files, "by N must give a single partition");

    check(partition_files_by_count({}, 4).empty(), "no files must give no partitions");
    check(partition_files_by_count(files, 10).size() == 1 &&
              partition_files_by_count(files, 10)[0] == files,
          "count above the file total must give a single partition");

    check(throws_invalid_argument([&] { partition_files_by_count(files, 0); }),
          "count 0 must be rejected");
}

std::string temp_dir() {
    char pattern[] = "/tmp/curator-partition-XXXXXX";
    const char* created = mkdtemp(pattern);
    if (created == nullptr) {
        throw std::runtime_error("cannot create temp dir");
    }
    return created;
}

void write_file(const std::string& path, std::size_t bytes) {
    std::ofstream out(path.c_str(), std::ios::binary);
    if (!out) {
        throw std::runtime_error("cannot write " + path);
    }
    out << std::string(bytes, 'x');
}

void check_by_size() {
    using curator::partition_files_by_size;
    const std::string dir = temp_dir();
    const std::string small = dir + "/small.jsonl";
    const std::string large = dir + "/large.jsonl";
    write_file(small, 10);
    write_file(large, 90);

    // Two 10-byte files and one 90-byte file: the smallest-first packing puts the
    // 10s together and the 90 alone.
    const std::string small2 = dir + "/small2.jsonl";
    write_file(small2, 10);

    const auto packed = partition_files_by_size({large, small, small2}, 20);
    check(packed.size() == 2, "20-byte blocks must give 2 partitions");
    check(packed[0].size() == 2 && packed[1].size() == 1,
          "the two 10-byte files must share the first partition");
    check(packed[0][0] == small && packed[0][1] == small2,
          "files must be ordered smallest first");
    check(packed[1][0] == large, "the oversized file must stand alone");

    // An empty file still forms a partition (0 bytes fits any other partition, so
    // a blocksize below the next file's size keeps it separate).
    const std::string empty = dir + "/empty.jsonl";
    write_file(empty, 0);
    const auto with_empty = partition_files_by_size({empty, small}, 5);
    check(with_empty.size() == 2 && with_empty[0][0] == empty,
          "an empty file must not be dropped");
    check(with_empty[1][0] == small, "the second file must land in its own partition");
    // A file that exactly fills the blocksize still shares the partition.
    const auto exact = partition_files_by_size({empty, small}, 10);
    check(exact.size() == 1 && exact[0][0] == empty && exact[0][1] == small,
          "a file that fits exactly must not open a new partition");

    // A blocksize larger than everything gives one partition; smaller than a
    // single file gives one partition per file.
    check(partition_files_by_size({small, large}, 1000).size() == 1, "large blocksize");
    check(partition_files_by_size({small, large}, 1).size() == 2, "blocksize below any file");

    check(partition_files_by_size({}, 100).empty(), "no files must give no partitions");
    check(throws_invalid_argument([&] { partition_files_by_size({small}, 0); }),
          "blocksize 0 must be rejected");

    unlink(small.c_str());
    unlink(small2.c_str());
    unlink(large.c_str());
    unlink(empty.c_str());
    rmdir(dir.c_str());
}

void check_parse_blocksize() {
    using curator::parse_blocksize;
    check(parse_blocksize("1b") == 1, "1b");
    check(parse_blocksize("1kb") == 1000, "1kb is decimal");
    check(parse_blocksize("1kib") == 1024, "1kib is binary");
    check(parse_blocksize("2mb") == 2000000, "2mb");
    check(parse_blocksize("2mib") == 2LL * 1024 * 1024, "2mib");
    check(parse_blocksize("1gb") == 1000000000LL, "1gb");
    check(parse_blocksize("1gib") == 1LL << 30, "1gib");
    check(parse_blocksize("1.5kib") == 1536, "fractional sizes are allowed");
    check(parse_blocksize("1024") == 1024, "plain byte count");
    check(parse_blocksize("2KIB") == 2048, "suffixes are case-insensitive");
    check(parse_blocksize("") == 0, "empty text parses to 0");
}

}  // namespace

int main() {
    try {
        check_by_count();
        check_by_size();
        check_parse_blocksize();
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
    return 0;
}
