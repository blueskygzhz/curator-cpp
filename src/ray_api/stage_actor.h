#ifndef CURATOR_RAY_API_STAGE_ACTOR_H
#define CURATOR_RAY_API_STAGE_ACTOR_H

// Declaration of the Ray actor that runs one curator::ProcessingStage on a worker. The driver and
// the worker shared library must agree on the class shape, because the FunctionDescriptors created
// by RAY_REMOTE on the driver side resolve to the implementations the Ray workers load from
// libcurator-ray-worker.so (via code_search_path).
//
// A stage crosses the process boundary as its registry identity — class name plus JSON config
// (stages/registry.h) — never as an object: libray_api serializes arguments with msgpack, which
// cannot carry a polymorphic stage. Batches travel as JSONL text for the same reason.

#include <memory>
#include <mutex>
#include <string>
#include <vector>

namespace curator {
class ProcessingStage;
}  // namespace curator

class StageActor {
public:
    // Actor factory: libray_api requires this exact form (a static function returning a plain
    // pointer). RAY_REMOTE(RAY_FUNC(Class::Member)) and RAY_REMOTE(&Class::Class) do not compile.
    //
    // retry_config_json carries the effective per-stage knobs the driver already resolved
    // (stage_num_setup_attempts / stage_num_run_attempts / stage_ignore_failures /
    // stage_reset_workers_on_failure in backends/pipeline_spec.h): a JSON object
    // {"num_setup_attempts":N,"num_run_attempts":N,"ignore_failures":bool,
    //  "reset_workers_on_failure":bool}. Passed as a plain string, like class_name/config_json,
    // because this is a msgpack actor-creation argument.
    static StageActor* FactoryCreate(std::string class_name, std::string config_json,
                                     std::string retry_config_json);

    ~StageActor();

    // Builds the stage (once) and runs its per-node + per-worker setup hooks. Returns "" or an
    // error message.
    std::string Init();

    // Runs one batch (JSONL text) through process_data, after setup() when Init has not done it.
    // Returns "OK\n<output JSONL>", "ERR\n<message>" (failed, no restart needed) or
    // "ERRRESTART\n<message>" (failed and, per reset_workers_on_failure, this actor must be
    // replaced before further batches are assigned to its slot). Failures are returned rather
    // than thrown so one bad batch cannot abort the worker process.
    std::string ProcessBatch(std::string batch_jsonl);

    // Small status of one output produced by this actor: "OK\n<size>" (size of the payload), or the
    // failure marker ("ERR\n<msg>" / "ERRRESTART\n<msg>"). Called on the producing actor, which holds the
    // output in its local object store, so the driver never pulls the payload of an intermediate output.
    std::string StatusOf(std::string output);

    // Fixed-arity variants for upstream-aligned calls: N upstream outputs, each one "OK\n<jsonl>",
    // "ERR\n<msg>" or "ERRRESTART\n<msg>", arrive as N top-level ObjectRef arguments. Each input task is
    // processed separately (upstream's default process_batch maps process() over the input tasks): a single
    // input returns "OK\n<payload>"; N > 1 returns "OKM\n<count>\n<len>\n<payload>..." with one framed output
    // per input, or a failure marker for the whole call. N is capped at kMaxBatchArity (C++ cannot take a
    // variable-length list of refs; see the near-alignment notes).
    std::string ProcessBatch2(std::string a1, std::string a2);
    std::string ProcessBatch3(std::string a1, std::string a2, std::string a3);
    std::string ProcessBatch4(std::string a1, std::string a2, std::string a3, std::string a4);
    std::string ProcessBatch5(std::string a1, std::string a2, std::string a3, std::string a4, std::string a5);
    std::string ProcessBatch6(std::string a1, std::string a2, std::string a3, std::string a4, std::string a5,
                              std::string a6);
    std::string ProcessBatch7(std::string a1, std::string a2, std::string a3, std::string a4, std::string a5,
                              std::string a6, std::string a7);
    std::string ProcessBatch8(std::string a1, std::string a2, std::string a3, std::string a4, std::string a5,
                              std::string a6, std::string a7, std::string a8);
    std::string ProcessBatch9(std::string a1, std::string a2, std::string a3, std::string a4, std::string a5,
                              std::string a6, std::string a7, std::string a8, std::string a9);
    std::string ProcessBatch10(std::string a1, std::string a2, std::string a3, std::string a4, std::string a5,
                               std::string a6, std::string a7, std::string a8, std::string a9, std::string a10);
    std::string ProcessBatch11(std::string a1, std::string a2, std::string a3, std::string a4, std::string a5,
                               std::string a6, std::string a7, std::string a8, std::string a9, std::string a10,
                               std::string a11);
    std::string ProcessBatch12(std::string a1, std::string a2, std::string a3, std::string a4, std::string a5,
                               std::string a6, std::string a7, std::string a8, std::string a9, std::string a10,
                               std::string a11, std::string a12);
    std::string ProcessBatch13(std::string a1, std::string a2, std::string a3, std::string a4, std::string a5,
                               std::string a6, std::string a7, std::string a8, std::string a9, std::string a10,
                               std::string a11, std::string a12, std::string a13);
    std::string ProcessBatch14(std::string a1, std::string a2, std::string a3, std::string a4, std::string a5,
                               std::string a6, std::string a7, std::string a8, std::string a9, std::string a10,
                               std::string a11, std::string a12, std::string a13, std::string a14);
    std::string ProcessBatch15(std::string a1, std::string a2, std::string a3, std::string a4, std::string a5,
                               std::string a6, std::string a7, std::string a8, std::string a9, std::string a10,
                               std::string a11, std::string a12, std::string a13, std::string a14, std::string a15);
    std::string ProcessBatch16(std::string a1, std::string a2, std::string a3, std::string a4, std::string a5,
                               std::string a6, std::string a7, std::string a8, std::string a9, std::string a10,
                               std::string a11, std::string a12, std::string a13, std::string a14, std::string a15,
                               std::string a16);
    static constexpr int kMaxBatchArity = 16;

private:
    // The shared body of the fixed-arity variants: pass-through of failures, otherwise one batch.
    std::string ProcessUpstreamOutputs(const std::vector<std::string>& outputs);

    StageActor(std::string class_name, std::string config_json, std::string retry_config_json);

    // One-time hooks before this actor's first batch: setup_on_node then setup, in the upstream
    // XennaStageAdapter order. See ray_worker.cc for why the ids are empty. setup() is retried
    // num_setup_attempts_ times (cosmos_xenna.ray_utils.stage_worker._perform_setup_in_thread);
    // setup_on_node() always runs once (upstream's num_node_setup_retries is hardcoded to 1).
    void Setup();

    std::string class_name_;
    std::string config_json_;
    long long num_setup_attempts_ = 1;
    long long num_run_attempts_ = 1;
    bool ignore_failures_ = false;
    bool reset_workers_on_failure_ = false;
    std::string error_;  // non-empty when construction or setup failed
    // Opaque so this header does not pull in curator/ transitively; see ray_worker.cc.
    std::shared_ptr<curator::ProcessingStage> stage_;
    bool initialized_ = false;
    // Guards the one-time build and setup in Init(). Batches run without it, so calls on one actor
    // still overlap when max_concurrency allows; only the lazy first-use construction is serialised.
    std::mutex init_mutex_;
};

#endif
