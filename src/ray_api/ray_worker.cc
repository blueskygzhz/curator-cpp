// Ray worker for curator-ray-api: the actor that runs one pipeline stage, built as a shared library
// that Ray workers load through code_search_path. The stage is shipped as a registry identity
// (class name + JSON config) and rebuilt with curator::build_stage, so a worker-run stage is exactly
// the stage the driver planned with.
//
// Batches cross the process boundary as JSONL text: this is the boundary the JSONL io layer already
// guarantees byte-parity on, and libray_api's msgpack serializer cannot carry a DocumentBatch.

#include "stage_actor.h"
#include "rendezvous_port.h"

#include "curator/backends/rendezvous.h"
#include "curator/backends/utils.h"
#include "curator/stages/base.h"
#include "curator/stages/detail/fragments.h"
#include "curator/stages/registry.h"
#include "curator/stages/text/io/jsonl.h"
#include "curator/tasks/document.h"

#include <ray/api.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <cmath>
#include <cstring>
#include <exception>
#include <memory>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace {

// cosmos_xenna.utils.retry.do_with_retries: up to max_attempts calls to func, sleeping
// min(2**attempt, 16.0) seconds between a failed attempt and the next (attempt counted from 1
// after the failure that triggered it), and re-raising the last exception once attempts run out.
// func returns void; ProcessBatch's result is read back from the stage object it mutates.
template <typename Func>
void do_with_retries(Func&& func, long long max_attempts) {
    const long long attempts = max_attempts < 1 ? 1 : max_attempts;
    long long attempt = 0;
    while (true) {
        try {
            func();
            return;
        } catch (...) {
            ++attempt;
            if (attempt >= attempts) {
                throw;
            }
            const double sleep_s = std::min(std::pow(2.0, static_cast<double>(attempt)), 16.0);
            std::this_thread::sleep_for(std::chrono::duration<double>(sleep_s));
        }
    }
}

// retry_config_json keys set by backends/ray.cc's run_stage: the driver-resolved
// stage_num_setup_attempts / stage_num_run_attempts / stage_ignore_failures /
// stage_reset_workers_on_failure (backends/pipeline_spec.h).
long long retry_config_int(const curator::JsonMap& config, const char* key, long long fallback) {
    const auto it = config.find(key);
    if (it == config.end()) {
        return fallback;
    }
    return curator::detail::fragment_to_int(it->second);
}

bool retry_config_bool(const curator::JsonMap& config, const char* key, bool fallback) {
    const auto it = config.find(key);
    if (it == config.end()) {
        return fallback;
    }
    return it->second == "true";
}

}  // namespace

StageActor::StageActor(std::string class_name, std::string config_json,
                       std::string retry_config_json)
    : class_name_(std::move(class_name)), config_json_(std::move(config_json)) {
    if (!retry_config_json.empty()) {
        const curator::JsonMap retry_config = curator::decode_json_object(retry_config_json);
        num_setup_attempts_ = retry_config_int(retry_config, "num_setup_attempts", 1);
        num_run_attempts_ = retry_config_int(retry_config, "num_run_attempts", 1);
        ignore_failures_ = retry_config_bool(retry_config, "ignore_failures", false);
        reset_workers_on_failure_ = retry_config_bool(retry_config, "reset_workers_on_failure", false);
    }
}

StageActor::~StageActor() = default;

StageActor* StageActor::FactoryCreate(std::string class_name, std::string config_json,
                                      std::string retry_config_json) {
    return new StageActor(std::move(class_name), std::move(config_json),
                          std::move(retry_config_json));
}

std::string StageActor::Init() {
    std::lock_guard<std::mutex> lock(init_mutex_);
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
// run on this actor before its first batch, node first (the upstream order). Only setup() retries
// (num_setup_attempts_: stage_num_setup_attempts, cosmos_xenna's num_setup_retries); setup_on_node
// always runs once, matching upstream's hardcoded num_node_setup_retries=1.
void StageActor::Setup() {
    if (initialized_ || !stage_) {
        return;
    }
    // libray_api exposes neither the acting node's id nor this actor's worker id, so the hooks get
    // an empty id: the upstream WorkerMetadata/NodeInfo objects are not available through the C++
    // API. Stages that only need the hook to run (polling a node-local cache, opening the stage's
    // own resources) work unchanged; a stage keying off the id cannot be served.
    stage_->setup_on_node("");
    curator::ProcessingStage* stage = stage_.get();
    do_with_retries([stage]() { stage->setup(""); }, num_setup_attempts_);
    initialized_ = true;
}

namespace {

bool has_failure_prefix(const std::string& output) {
    return output.rfind("ERR\n", 0) == 0 || output.rfind("ERRRESTART\n", 0) == 0;
}

std::string strip_status_prefix(const std::string& output) {
    return output.rfind("OK\n", 0) == 0 ? output.substr(3) : output;
}

}  // namespace

std::string StageActor::ProcessBatch(std::string batch_jsonl) {
    // A batch passed as an upstream output carries its status prefix ("OK\n<jsonl>"); a failure marker is
    // passed through unchanged (this call's result). Raw JSONL (an initial input) has neither prefix.
    if (has_failure_prefix(batch_jsonl)) {
        return batch_jsonl;
    }
    if (batch_jsonl.rfind("OK\n", 0) == 0) {
        batch_jsonl.erase(0, 3);
    }
    // Build and set up once (Init takes init_mutex_). The batch itself runs without a lock, so
    // calls on this actor still overlap as max_concurrency allows.
    const std::string build_error = Init();
    if (!build_error.empty()) {
        return "ERR\n" + build_error;
    }
    curator::ProcessingStage* stage = stage_.get();
    try {
        std::istringstream input(batch_jsonl);
        curator::DocumentBatch batch = curator::read_jsonl(input);
        const std::vector<std::string> columns = batch.columns;
        // num_run_attempts_ (stage_num_run_attempts: cosmos_xenna's num_run_retries) retries
        // process_data() itself; a fresh deserialize per attempt would need the original batch
        // text kept around, but process_data takes its input by value and upstream's own retry
        // comment (stage_worker.py) already flags in-place mutation across attempts as a known
        // sharp edge, so one DocumentBatch is reused as-is across attempts here too.
        curator::DocumentBatch output;
        do_with_retries([&]() { output = stage->process_data(batch); }, num_run_attempts_);
        // Keep the stage's column set when it produced one; an empty result must still emit the
        // schema the pipeline agreed on so the driver's column union is stable.
        if (output.columns.empty()) {
            output.columns = columns;
        }
        std::ostringstream text;
        curator::write_jsonl(output, text);
        return "OK\n" + text.str();
    } catch (const std::exception& error) {
        const std::string message = std::string(stage->class_name()) + " failed: " + error.what();
        // cosmos_xenna.ray_utils.stage_worker._process_data: the restart signal only exists on the
        // ignore_failures branch (FailureInfo.should_restart_worker=restart_workers_on_failure);
        // when ignore_failures is false the driver aborts the whole stage, so no actor outlives
        // this failure for the signal to matter.
        if (ignore_failures_ && reset_workers_on_failure_) {
            return "ERRRESTART\n" + message;
        }
        return "ERR\n" + message;
    }
}

std::string StageActor::StatusOf(std::string output) {
    if (has_failure_prefix(output)) {
        return output;
    }
    const std::string payload = strip_status_prefix(output);
    return "OK\n" + std::to_string(payload.size());
}

std::string StageActor::ProcessUpstreamOutputs(const std::vector<std::string>& outputs) {
    // A failed upstream output is this call's result: it is not processed, so the driver sees the same
    // failure marker the upstream stage produced, and its ignore_failures / restart policy applies once.
    for (const std::string& output : outputs) {
        if (has_failure_prefix(output)) {
            return output;
        }
    }
    // Concatenate the payloads ("OK\n" stripped), one JSONL record per line.
    std::string joined;
    for (const std::string& output : outputs) {
        std::string payload = strip_status_prefix(output);
        if (payload.empty()) {
            continue;
        }
        joined += payload;
        if (joined.back() != '\n') {
            joined.push_back('\n');
        }
    }
    if (joined.empty()) {
        // An empty upstream output carries no records (as in the actor-pool path): nothing to process.
        return "OK\n";
    }
    return ProcessBatch(std::move(joined));
}

std::string StageActor::ProcessBatch2(std::string a1, std::string a2) {
    return ProcessUpstreamOutputs({std::move(a1), std::move(a2)});
}

std::string StageActor::ProcessBatch3(std::string a1, std::string a2, std::string a3) {
    return ProcessUpstreamOutputs({std::move(a1), std::move(a2), std::move(a3)});
}

std::string StageActor::ProcessBatch4(std::string a1, std::string a2, std::string a3, std::string a4) {
    return ProcessUpstreamOutputs({std::move(a1), std::move(a2), std::move(a3), std::move(a4)});
}

std::string StageActor::ProcessBatch5(std::string a1, std::string a2, std::string a3, std::string a4,
                                      std::string a5) {
    return ProcessUpstreamOutputs({std::move(a1), std::move(a2), std::move(a3), std::move(a4), std::move(a5)});
}

std::string StageActor::ProcessBatch6(std::string a1, std::string a2, std::string a3, std::string a4,
                                      std::string a5, std::string a6) {
    return ProcessUpstreamOutputs(
        {std::move(a1), std::move(a2), std::move(a3), std::move(a4), std::move(a5), std::move(a6)});
}

std::string StageActor::ProcessBatch7(std::string a1, std::string a2, std::string a3, std::string a4,
                                      std::string a5, std::string a6, std::string a7) {
    return ProcessUpstreamOutputs({std::move(a1), std::move(a2), std::move(a3), std::move(a4), std::move(a5),
                                   std::move(a6), std::move(a7)});
}

std::string StageActor::ProcessBatch8(std::string a1, std::string a2, std::string a3, std::string a4,
                                      std::string a5, std::string a6, std::string a7, std::string a8) {
    return ProcessUpstreamOutputs({std::move(a1), std::move(a2), std::move(a3), std::move(a4), std::move(a5),
                                   std::move(a6), std::move(a7), std::move(a8)});
}

namespace {

// The number of picks of _get_rendevous_params_for_node (actor_pool.py line 387).
constexpr int kRendezvousPicks = 100;

// A TCP port the OS reports as free: bind to port 0 and read back the port chosen for the socket (portpicker's
// pick_unused_port). The port stays free only until the socket is closed, as with upstream.
long long os_free_tcp_port() {
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        throw std::runtime_error(std::string("cannot create a socket to pick a rendezvous port: ") +
                                 std::strerror(errno));
    }
    sockaddr_in addr;
    std::memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = 0;
    if (::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
        const std::string reason = std::strerror(errno);
        ::close(fd);
        throw std::runtime_error("cannot bind a socket to pick a rendezvous port: " + reason);
    }
    socklen_t length = sizeof(addr);
    if (::getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &length) != 0) {
        const std::string reason = std::strerror(errno);
        ::close(fd);
        throw std::runtime_error("cannot read the picked rendezvous port: " + reason);
    }
    ::close(fd);
    return static_cast<long long>(ntohs(addr.sin_port));
}

}  // namespace

long long PickRendezvousPort(std::vector<long long> used_ports) {
    const std::set<long long> used(used_ports.begin(), used_ports.end());
    return curator::choose_rendezvous_port(os_free_tcp_port, used, kRendezvousPicks);
}

RAY_REMOTE(PickRendezvousPort);
RAY_REMOTE(StageActor::FactoryCreate, &StageActor::Init, &StageActor::ProcessBatch,
           &StageActor::StatusOf, &StageActor::ProcessBatch2, &StageActor::ProcessBatch3,
           &StageActor::ProcessBatch4, &StageActor::ProcessBatch5, &StageActor::ProcessBatch6,
           &StageActor::ProcessBatch7, &StageActor::ProcessBatch8);
