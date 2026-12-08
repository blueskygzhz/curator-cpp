// Ray worker for curator-ray-api: the actor that runs one pipeline stage, built as a shared library
// that Ray workers load through code_search_path. The stage is shipped as a registry identity
// (class name + JSON config) and rebuilt with curator::build_stage, so a worker-run stage is exactly
// the stage the driver planned with.
//
// Batches cross the process boundary as JSONL text: this is the boundary the JSONL io layer already
// guarantees byte-parity on, and libray_api's msgpack serializer cannot carry a DocumentBatch.

#include "stage_actor.h"

#include "curator/stages/base.h"
#include "curator/stages/registry.h"
#include "curator/stages/text/io/jsonl.h"
#include "curator/tasks/document.h"

#include <ray/api.h>

#include <exception>
#include <memory>
#include <sstream>
#include <utility>

StageActor::StageActor(std::string class_name, std::string config_json)
    : class_name_(std::move(class_name)), config_json_(std::move(config_json)) {}

StageActor::~StageActor() = default;

StageActor* StageActor::FactoryCreate(std::string class_name, std::string config_json) {
    return new StageActor(std::move(class_name), std::move(config_json));
}

std::string StageActor::Init() {
    if (stage_ || !error_.empty()) {
        return error_;
    }
    try {
        stage_ = curator::build_stage(class_name_, config_json_);
    } catch (const std::exception& error) {
        error_ = std::string("cannot build stage ") + class_name_ + ": " + error.what();
        return error_;
    }
    try {
        Setup();
    } catch (const std::exception& error) {
        error_ = std::string("stage ") + class_name_ + " setup failed: " + error.what();
    }
    return error_;
}

// XennaStageAdapter.setup_on_node / setup for one actor: one worker per actor here, so both hooks
// run on this actor before its first batch, node first (the upstream order).
void StageActor::Setup() {
    if (initialized_ || !stage_) {
        return;
    }
    // libray_api exposes neither the acting node's id nor this actor's worker id, so the hooks get
    // an empty id: the upstream WorkerMetadata/NodeInfo objects are not available through the C++
    // API. Stages that only need the hook to run (polling a node-local cache, opening the stage's
    // own resources) work unchanged; a stage keying off the id cannot be served.
    stage_->setup_on_node("");
    stage_->setup("");
    initialized_ = true;
}

std::string StageActor::ProcessBatch(std::string batch_jsonl) {
    if (!stage_ || !error_.empty()) {
        const std::string build_error = Init();
        if (!build_error.empty()) {
            return "ERR\n" + build_error;
        }
    }
    curator::ProcessingStage* stage = stage_.get();
    try {
        Setup();
        std::istringstream input(batch_jsonl);
        curator::DocumentBatch batch = curator::read_jsonl(input);
        const std::vector<std::string> columns = batch.columns;
        curator::DocumentBatch output = stage->process_data(std::move(batch));
        // Keep the stage's column set when it produced one; an empty result must still emit the
        // schema the pipeline agreed on so the driver's column union is stable.
        if (output.columns.empty()) {
            output.columns = columns;
        }
        std::ostringstream text;
        curator::write_jsonl(output, text);
        return "OK\n" + text.str();
    } catch (const std::exception& error) {
        return std::string("ERR\n") + stage->class_name() + " failed: " + error.what();
    }
}

RAY_REMOTE(StageActor::FactoryCreate, &StageActor::Init, &StageActor::ProcessBatch);
