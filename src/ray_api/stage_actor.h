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
#include <string>

namespace curator {
class ProcessingStage;
}  // namespace curator

class StageActor {
public:
    // Actor factory: libray_api requires this exact form (a static function returning a plain
    // pointer). RAY_REMOTE(RAY_FUNC(Class::Member)) and RAY_REMOTE(&Class::Class) do not compile.
    static StageActor* FactoryCreate(std::string class_name, std::string config_json);

    ~StageActor();

    // Builds the stage (once) and runs its per-node + per-worker setup hooks. Returns "" or an
    // error message.
    std::string Init();

    // Runs one batch (JSONL text) through process_data, after setup() when Init has not done it.
    // Returns "OK\n<output JSONL>" or "ERR\n<message>". Failures are returned rather than thrown so
    // one bad batch cannot abort the worker process.
    std::string ProcessBatch(std::string batch_jsonl);

private:
    StageActor(std::string class_name, std::string config_json);

    // One-time hooks before this actor's first batch: setup_on_node then setup, in the upstream
    // XennaStageAdapter order. See ray_worker.cc for why the ids are empty.
    void Setup();

    std::string class_name_;
    std::string config_json_;
    std::string error_;  // non-empty when construction or setup failed
    // Opaque so this header does not pull in curator/ transitively; see ray_worker.cc.
    std::shared_ptr<curator::ProcessingStage> stage_;
    bool initialized_ = false;
};

#endif
