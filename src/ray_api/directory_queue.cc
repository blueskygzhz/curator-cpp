#include "directory_queue.h"

#include <dirent.h>
#include <sys/stat.h>

#include <algorithm>
#include <cstdio>
#include <fstream>
#include <sstream>
#include <stdexcept>
#include <utility>

#include "curator/stages/text/io/jsonl.h"
#include "curator/tasks/document.h"

namespace curator {
namespace {

// The termination item of the input directory (upstream's None task).
const char* const kStopName = "STOP";

bool ends_with(const std::string& text, const std::string& suffix) {
    return text.size() >= suffix.size() && text.compare(text.size() - suffix.size(), suffix.size(), suffix) == 0;
}

bool is_regular_file(const std::string& path) {
    struct stat info;
    return stat(path.c_str(), &info) == 0 && S_ISREG(info.st_mode);
}

std::string strip_trailing_slashes(std::string path) {
    while (path.size() > 1 && path.back() == '/') {
        path.pop_back();
    }
    return path;
}

// mkdir -p.
void make_directories(const std::string& path) {
    std::string partial;
    for (const char c : path) {
        partial.push_back(c);
        if (c == '/' && partial.size() > 1) {
            mkdir(partial.c_str(), 0755);
        }
    }
    mkdir(path.c_str(), 0755);
}

std::string read_text_file(const std::string& path) {
    std::ifstream in(path.c_str(), std::ios::binary);
    if (!in) {
        throw std::invalid_argument("cannot read input file: " + path);
    }
    std::ostringstream buffer;
    buffer << in.rdbuf();
    return buffer.str();
}

}  // namespace

DirectoryQueue::DirectoryQueue(const std::string& input_dir, const std::string& output_dir,
                               const PipelineOutput& output)
    : input_dir_(strip_trailing_slashes(input_dir)), output_dir_(strip_trailing_slashes(output_dir)), output_(output) {
    struct stat input_info;
    if (stat(input_dir_.c_str(), &input_info) != 0 || !S_ISDIR(input_info.st_mode)) {
        throw std::invalid_argument("serving input queue is not a directory: " + input_dir);
    }
    make_directories(output_dir_);
    struct stat output_info;
    if (stat(output_dir_.c_str(), &output_info) != 0 || !S_ISDIR(output_info.st_mode)) {
        throw std::invalid_argument("cannot create the serving output directory: " + output_dir);
    }
    if (output_info.st_dev == input_info.st_dev && output_info.st_ino == input_info.st_ino) {
        throw std::invalid_argument("the serving output directory must differ from the input queue directory");
    }
}

void DirectoryQueue::scan() {
    DIR* handle = opendir(input_dir_.c_str());
    if (handle == nullptr) {
        throw std::runtime_error("cannot list the serving input queue: " + input_dir_);
    }
    std::vector<std::string> names;
    bool stop_present = false;
    while (dirent* entry = readdir(handle)) {
        const std::string name = entry->d_name;
        if (name == kStopName) {
            stop_present = true;
            continue;
        }
        if (name.empty() || name[0] == '.' || !ends_with(name, ".jsonl")) {
            continue;
        }
        if (delivered_.count(name) == 0) {
            names.push_back(name);
        }
    }
    closedir(handle);
    std::sort(names.begin(), names.end());
    for (const std::string& name : names) {
        if (is_regular_file(input_dir_ + "/" + name)) {
            Entry input;
            input.name = name;
            pending_.push_back(input);
        }
    }
    if (stop_present && is_regular_file(input_dir_ + "/" + kStopName)) {
        Entry stop;
        stop.name = kStopName;
        stop.stop = true;
        pending_.push_back(stop);
    }
}

ServingInput DirectoryQueue::next_input(std::string* text) {
    if (stopped_) {
        return ServingInput::kStop;
    }
    if (pending_.empty()) {
        scan();
    }
    if (pending_.empty()) {
        return ServingInput::kEmpty;
    }
    const Entry entry = pending_.front();
    pending_.pop_front();
    if (entry.stop) {
        stopped_ = true;
        return ServingInput::kStop;
    }
    *text = read_text_file(input_dir_ + "/" + entry.name);
    names_.push_back(entry.name);
    delivered_.insert(entry.name);
    return ServingInput::kItem;
}

void DirectoryQueue::put_result(std::size_t index, const std::string& text) {
    if (index >= names_.size()) {
        throw std::logic_error("serving result for an input that was never taken");
    }
    // A result with no records (every record dropped) has no file: the CLI's empty-output line is not a record.
    if (count_jsonl_records(text) == 0) {
        return;
    }
    const std::string& name = names_[index];
    std::istringstream input(text);
    const DocumentBatch batch = read_jsonl(input);
    const std::vector<std::string>& fields = output_.fields.empty() ? batch.columns : output_.fields;

    const std::string temporary = output_dir_ + "/." + name + ".tmp";
    const std::string final_path = output_dir_ + "/" + name;
    {
        std::ofstream out(temporary.c_str(), std::ios::binary);
        if (!out) {
            throw std::runtime_error("cannot open output file: " + temporary);
        }
        if (!batch.records.empty()) {
            write_jsonl(batch, out, fields, output_.force_ascii);
        }
        out.flush();
        if (!out) {
            throw std::runtime_error("failed to write output file: " + temporary);
        }
    }
    if (std::rename(temporary.c_str(), final_path.c_str()) != 0) {
        throw std::runtime_error("cannot move the result into place: " + final_path);
    }
    ++results_;
}

}  // namespace curator
