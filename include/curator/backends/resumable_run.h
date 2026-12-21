#ifndef CURATOR_BACKENDS_RESUMABLE_RUN_H
#define CURATOR_BACKENDS_RESUMABLE_RUN_H

// Pipeline.run(checkpoint_path=...) around an executor: the C++ counterpart of
// nemo_curator/pipeline/pipeline.py's resumability path. The source state is a file/JSON
// ResumabilityState instead of the LMDB-backed ResumabilityActor.
//
// Granularity is the source (one input batch = one source partition). A source is completed as soon as
// its outputs are written, not at the end of the run, so a failure only loses the sources still in flight.

#include <functional>
#include <string>
#include <vector>

#include "curator/backends/pipeline_spec.h"

namespace curator {

struct ResumableRunResult {
    // Sources that were run in this call, in input order.
    std::vector<std::size_t> ran_indices;
    // Sources that were already complete and were skipped.
    std::vector<std::size_t> skipped_indices;
    // Sources that were run but did not complete (a stage failed one of their calls, with ignore_failures). They
    // stay pending and run again on the next call.
    std::vector<std::size_t> failed_indices;
};

// Reports one finished source: its outputs in order, and whether every stage succeeded for it.
using SourceDone = std::function<void(std::size_t source_index, const std::vector<std::string>& outputs, bool ok)>;

// Runs the kept sources. It must report each of them through `done` exactly once, as it finishes; a source that is
// never reported stays pending. An exception ends the call; sources already reported stay complete.
using ExecuteKept = std::function<void(const std::vector<std::size_t>& kept_indices, const SourceDone& done)>;

// Durably writes the outputs of one successful source. It is called before the source is marked complete, so a crash
// in between leaves the source pending (it runs again), never complete without output.
using WriteSourceOutput = std::function<void(std::size_t source_index, const std::vector<std::string>& outputs)>;

// validate_resumable: the Pipeline.run check. Throws std::invalid_argument with the upstream message when a stage is
// not resumable. A barrier stage is treated as not resumable: its output depends on every input at once.
void validate_resumable(const std::vector<StagePlan>& plans);

// run_resumable_pipeline:
//  1. validates the plans;
//  2. skips the sources already complete (throws std::invalid_argument("No tasks to process, can't continue") when
//     nothing is left, matching the upstream executor error on an empty task stream);
//  3. emits +1 for every kept source (its batch was emitted);
//  4. calls execute(kept, done); for each reported success it writes the output, then emits -1 (its sink output was
//     consumed), which completes the source in the checkpoint.
// `source_ids` holds one deterministic id per source, parallel to the inputs.
ResumableRunResult run_resumable_pipeline(const std::vector<StagePlan>& plans, const std::string& checkpoint_path,
                                          const std::string& writer_id, const std::vector<std::string>& source_ids,
                                          const ExecuteKept& execute, const WriteSourceOutput& write_output);

}  // namespace curator

#endif
