// Golden test for split_jsonl_file_by_size (port of nemo_curator/utils/split_large_files.py).
//
// tests/fixtures/split_jsonl_golden.txt was produced by the upstream Python implementation
// (see the generator notes in the fixture header). This test regenerates the same inputs, runs
// the C++ split, and requires the same output names, byte sizes and sha256 for every shard, and
// that the shards concatenate back to the input.

#include "curator/utils/split_large_files.h"

#include "detail/sha256.h"

#include <dirent.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cstdlib>
#include <fstream>
#include <functional>
#include <iostream>
#include <map>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

void check(bool passed, const std::string& message) {
    if (!passed) {
        throw std::runtime_error(message);
    }
}

std::string regular(int n, int start, const std::string& eol) {
    std::string out;
    for (int i = start; i < start + n; ++i) {
        out += "{\"id\":" + std::to_string(i) + ",\"text\":\"" + std::string(40 + i % 7, 'x') + "\"}" + eol;
    }
    return out;
}

// Same inputs as /tmp/gen_split_golden.py cases().
std::string case_input(const std::string& name) {
    if (name == "regular") {
        return regular(3000, 0, "\n");
    }
    if (name == "no_eol") {
        std::string data = regular(3000, 0, "\n");
        data.pop_back();
        return data;
    }
    if (name == "crlf_big_first") {
        return "{\"big\":\"" + std::string(200000, 'y') + "\"}\r\n" + regular(2000, 0, "\r\n");
    }
    if (name == "big_middle") {
        return regular(500, 0, "\n") + "{\"big\":\"" + std::string(100000, 'z') + "\"}\n" + regular(500, 500, "\n");
    }
    if (name == "unicode") {
        std::string data;
        for (int i = 0; i < 1500; ++i) {
            std::string accents;
            for (int k = 0; k < i % 5; ++k) {
                accents += "\xc3\xa9";
            }
            data += "{\"id\":" + std::to_string(i) + ",\"text\":\"\xc3\xa9\xe4\xb8\xad" + accents + "\"}\n";
        }
        return data;
    }
    if (name == "empty") {
        return "";
    }
    throw std::runtime_error("unknown case " + name);
}

struct ExpectedShard {
    std::string file;
    long long bytes;
    std::string sha256;
};

struct GoldenCase {
    std::string name;
    double target_mb;
    std::vector<ExpectedShard> shards;
};

std::vector<GoldenCase> load_golden(const std::string& path) {
    std::ifstream in(path.c_str());
    check(static_cast<bool>(in), "cannot read fixture " + path);
    std::vector<GoldenCase> cases;
    std::string line;
    while (std::getline(in, line)) {
        if (line.empty()) {
            continue;
        }
        std::istringstream fields(line);
        if (line.compare(0, 5, "case ") == 0) {
            GoldenCase golden;
            std::string keyword;
            fields >> keyword >> golden.name >> golden.target_mb;
            cases.push_back(golden);
            continue;
        }
        check(!cases.empty(), "shard line before any case header");
        ExpectedShard shard;
        fields >> shard.file >> shard.bytes >> shard.sha256;
        cases.back().shards.push_back(shard);
    }
    return cases;
}

std::vector<std::string> list_dir(const std::string& dir) {
    std::vector<std::string> names;
    DIR* handle = opendir(dir.c_str());
    if (handle == nullptr) {
        return names;
    }
    while (dirent* entry = readdir(handle)) {
        const std::string name = entry->d_name;
        if (name != "." && name != "..") {
            names.push_back(name);
        }
    }
    closedir(handle);
    return names;
}

std::string read_file(const std::string& path) {
    std::ifstream in(path.c_str(), std::ios::binary);
    std::ostringstream buffer;
    buffer << in.rdbuf();
    return buffer.str();
}

// Shard index parsed from "data_<n>.jsonl" so shards can be concatenated in order.
long long shard_index(const std::string& name) {
    const std::size_t underscore = name.rfind('_');
    return std::atoll(name.substr(underscore + 1).c_str());
}

void run_case(const GoldenCase& golden, const std::string& root) {
    const std::string case_dir = root + "/" + golden.name;
    const std::string in_dir = case_dir + "/in";
    const std::string out_dir = case_dir + "/out";
    check(system(("mkdir -p '" + in_dir + "' '" + out_dir + "'").c_str()) == 0, "mkdir failed");
    const std::string input = in_dir + "/data.jsonl";
    {
        std::ofstream out(input.c_str(), std::ios::binary);
        const std::string data = case_input(golden.name);
        out.write(data.data(), static_cast<std::streamsize>(data.size()));
    }

    curator::split_jsonl_file_by_size(input, out_dir, golden.target_mb);

    std::vector<std::string> produced = list_dir(out_dir);
    std::sort(produced.begin(), produced.end());
    std::vector<std::string> expected;
    for (const ExpectedShard& shard : golden.shards) {
        expected.push_back(shard.file);
    }
    std::sort(expected.begin(), expected.end());
    check(produced == expected, golden.name + ": shard names differ from upstream");

    for (const ExpectedShard& shard : golden.shards) {
        const std::string content = read_file(out_dir + "/" + shard.file);
        check(static_cast<long long>(content.size()) == shard.bytes,
              golden.name + ": " + shard.file + " has " + std::to_string(content.size()) + " bytes, upstream " +
                  std::to_string(shard.bytes));
        check(curator::detail::sha256_hex(content) == shard.sha256,
              golden.name + ": " + shard.file + " content differs from upstream");
    }

    // Upstream property: the shards, in index order, reproduce the input exactly.
    std::vector<std::string> ordered = expected;
    std::sort(ordered.begin(), ordered.end(), [](const std::string& a, const std::string& b) {
        return shard_index(a) < shard_index(b);
    });
    std::string roundtrip;
    for (const std::string& file : ordered) {
        roundtrip += read_file(out_dir + "/" + file);
    }
    check(roundtrip == case_input(golden.name), golden.name + ": shards do not concatenate to the input");
    std::cout << golden.name << ": " << golden.shards.size() << " shard(s) match upstream\n";
}

}  // namespace

int main(int argc, char** argv) {
    if (argc != 2) {
        std::cerr << "usage: curator-split-large-files-tests <split_jsonl_golden.txt>\n";
        return 2;
    }
    char tmpl[] = "/tmp/curator_split_test_XXXXXX";
    if (mkdtemp(tmpl) == nullptr) {
        std::cerr << "cannot create temp dir\n";
        return 1;
    }
    const std::string root = tmpl;
    int status = 0;
    try {
        const std::vector<GoldenCase> cases = load_golden(argv[1]);
        check(!cases.empty(), "fixture has no cases");
        for (const GoldenCase& golden : cases) {
            run_case(golden, root);
        }
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        status = 1;
    }
    if (system(("rm -rf '" + root + "'").c_str()) != 0) {
        // best effort cleanup
    }
    return status;
}
