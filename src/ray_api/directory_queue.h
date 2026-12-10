#ifndef CURATOR_RAY_API_DIRECTORY_QUEUE_H
#define CURATOR_RAY_API_DIRECTORY_QUEUE_H

// DirectoryQueue: the serving queues of the Ray driver (curator-ray-api --execution-mode serving, or execution_mode
// "serving" in the executor config). A directory is the queue. Upstream's ServingQueues are two in-process
// multiprocessing queues; a C++ driver has no such queue, so the same two roles are played by directories:
//
//   * inputs: the regular files of the input directory whose names end in ".jsonl" and do not start with '.', taken in
//     file-name order. The directory is listed again when no file is pending, so a file that arrives later is taken by
//     a later poll. A file is delivered once per run. A producer must write each input under a name that does not end
//     in ".jsonl" (or starts with '.') and rename it into place when it is complete: a listing can see a file that is
//     still being written.
//   * stop: a regular file named STOP is the termination item (upstream's None task). It is delivered after the inputs
//     found in the same listing. The run ends once the loop is quiescent after it (no input queued or in a pool), so
//     an input taken before STOP is always processed, and its result written, before the run ends (see
//     ServingIoSource in backends/ray.cc). Upstream's loop ends at the None without draining; the driver adds the drain
//     so that STOP written next to unanswered inputs does not drop them. Files listed after STOP are not read.
//   * results: the output directory receives one file per input, under the input's file name, written under a
//     temporary name and renamed into place. The file holds the last stage's records, with the pipeline's output
//     fields (or the input's own columns when none are given), the same JSONL writer the one-shot driver uses. An input
//     whose records are all dropped by the pipeline has no result, so no file.
//
// Both directories are created or read by this class; the input directory must exist, and the output directory must
// be a different directory (otherwise results would be read back as inputs).

#include <cstddef>
#include <deque>
#include <set>
#include <string>
#include <vector>

#include "curator/backends/pipeline_spec.h"
#include "curator/backends/ray.h"

namespace curator {

class DirectoryQueue : public ServingIo {
public:
    // Throws std::invalid_argument when the input directory is missing, or when the output directory is the input
    // directory. Creates the output directory (and its parents) when it does not exist.
    DirectoryQueue(const std::string& input_dir, const std::string& output_dir, const PipelineOutput& output);

    // ServingIo
    ServingInput next_input(std::string* text) override;
    void put_result(std::size_t index, const std::string& text) override;

    // Inputs taken so far, and result files written so far.
    std::size_t inputs() const { return names_.size(); }
    std::size_t results() const { return results_; }

private:
    struct Entry {
        std::string name;
        bool stop = false;
    };

    // Adds the inputs of a fresh listing to the pending list, in file-name order, then the stop item when the STOP file
    // is present. Called only when nothing is pending.
    void scan();

    std::string input_dir_;
    std::string output_dir_;
    PipelineOutput output_;
    std::deque<Entry> pending_;
    std::set<std::string> delivered_;
    // File name of each input, by the index the executor numbers it with.
    std::vector<std::string> names_;
    std::size_t results_ = 0;
    bool stopped_ = false;
};

}  // namespace curator

#endif  // CURATOR_RAY_API_DIRECTORY_QUEUE_H
