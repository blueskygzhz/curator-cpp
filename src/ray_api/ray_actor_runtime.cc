// RayActorRuntime: the cosmos_xenna ActorRuntime on the Ray C++ API. See ray_actor_runtime.h for the mapping
// of each call and for the failure handling.

#include "ray_actor_runtime.h"

#include "cluster_cpus.h"
#include "rendezvous_port.h"

#include "curator/backends/pipeline_spec.h"
#include "curator/third_party/cosmos_xenna/pipelines/private/streaming_loop.h"

#include <ray/api/ray_exception.h>

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <set>
#include <sstream>
#include <stdexcept>
#include <thread>
#include <utility>

namespace curator {
namespace {

using cosmos_xenna::ray_utils::ActorHandle;
using cosmos_xenna::ray_utils::NcclRendevousParams;
using cosmos_xenna::ray_utils::ObjectHandle;
using cosmos_xenna::ray_utils::TaskResult;
using cosmos_xenna::ray_utils::TaskResultMetadata;

// Exception text from libray_api can carry bytes of a freed buffer once an actor has died. Keep the message
// readable in the log.
std::string printable(const std::string& text) {
    std::string out;
    for (const char c : text) {
        const unsigned char u = static_cast<unsigned char>(c);
        out.push_back((u >= 0x20 && u < 0x7f) || c == '\n' ? c : '?');
    }
    return out;
}

bool has_prefix(const std::string& text, const std::string& prefix) {
    return text.size() >= prefix.size() && text.compare(0, prefix.size(), prefix) == 0;
}

// Ray actor names take letters, digits, '_' and '-'; pool names contain spaces and dots.
std::string actor_name_for(const std::string& worker_id, long long generation) {
    std::string name;
    for (const char c : worker_id) {
        const bool plain = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' ||
                           c == '-';
        name.push_back(plain ? c : '_');
    }
    return name + "-g" + std::to_string(generation);
}

// Lexicographic order of sample keys: the input order of the run.
bool key_less(const std::vector<std::size_t>& a, const std::vector<std::size_t>& b) { return a < b; }

}  // namespace

RayActorRuntime::RayActorRuntime(std::vector<RayStageActorSpec> stages, double stall_timeout_s,
                                 ActorDeathPolicy actor_death, std::vector<ClusterNode> cluster_nodes)
    : stages_(std::move(stages)),
      stall_timeout_s_(stall_timeout_s),
      actor_death_(actor_death),
      counters_(stages_.size()),
      cluster_nodes_(std::move(cluster_nodes)) {
    if (!(stall_timeout_s_ > 0.0)) {
        throw std::invalid_argument("stall timeout must be positive");
    }
}

RayActorRuntime::~RayActorRuntime() {
    for (auto& entry : actors_) {
        try {
            entry.second.handle.Kill();
        } catch (const std::exception& error) {
            std::cerr << "curator-ray-api: killing " << entry.first << " failed: " << printable(error.what()) << "\n";
        } catch (...) {
            std::cerr << "curator-ray-api: killing " << entry.first << " failed\n";
        }
    }
}

double RayActorRuntime::now() const { return cosmos_xenna::pipelines::streaming::monotonic_clock_seconds(); }

RayActorRuntime::ObjectHandle RayActorRuntime::new_handle() { return next_handle_++; }

ObjectHandle RayActorRuntime::put_sample(std::vector<std::size_t> key, std::string text) {
    const ObjectHandle handle = new_handle();
    samples_[handle] = Sample{std::move(key), std::move(text)};
    return handle;
}

const std::string& RayActorRuntime::sample_text(ObjectHandle handle) const {
    return samples_.at(handle).text;
}

const std::vector<std::size_t>& RayActorRuntime::sample_key(ObjectHandle handle) const {
    return samples_.at(handle).key;
}

std::size_t RayActorRuntime::stage_of_worker(const std::string& worker_id) const {
    // A worker id is "<pool name>-<n>" with n a decimal count. Pool names may themselves contain '-', so the
    // match needs the whole remainder after the prefix to be digits.
    for (std::size_t stage = 0; stage < stages_.size(); ++stage) {
        const std::string prefix = stages_[stage].pool_name + "-";
        if (!has_prefix(worker_id, prefix) || worker_id.size() == prefix.size()) {
            continue;
        }
        const bool digits = std::all_of(worker_id.begin() + static_cast<std::ptrdiff_t>(prefix.size()),
                                        worker_id.end(), [](char c) { return c >= '0' && c <= '9'; });
        if (digits) {
            return stage;
        }
    }
    throw std::invalid_argument("no stage matches worker id " + worker_id);
}

ray::ActorHandle<StageActor> RayActorRuntime::spawn(std::size_t stage, const std::string& worker_id,
                                                    long long generation,
                                                    const std::map<std::string, std::string>& env_vars,
                                                    const std::string& node) {
    const RayStageActorSpec& spec = stages_[stage];
    // The pin comes first: a node that is not a Ray node throws here, before any actor is created.
    NodePin pin;
    const bool pinned = !cluster_nodes_.empty();
    if (pinned) {
        pin = node_pin_for(cluster_nodes_, node);
    }
    auto creator = ray::Actor(StageActor::FactoryCreate);
    creator.SetName(actor_name_for(worker_id, generation)).SetMaxRestarts(0);
    if (spec.max_concurrency > 1) {
        creator.SetMaxConcurrency(static_cast<int>(spec.max_concurrency));
    }
    // The stage's resources are the actor's, as in the actor-pool path and the scheduler's accounting. An SPMD actor is
    // one rank with one GPU, whatever the stage's GPUs per worker group are (actor_pool.py 686-694: one GPU per actor).
    creator.SetResource("CPU", spec.cpus);
    const double gpus = spec.is_spmd ? 1.0 : spec.gpus;
    if (gpus > 0) {
        creator.SetResource("GPU", gpus);
    }
    if (pinned) {
        // upstream actor_pool.py 716-727 (NodeAffinitySchedulingStrategy(node_id, soft=False)): the node's own resource
        // at a sliver lets only that node run the actor.
        creator.SetResource(pin.resource, pin.amount);
    }
    if (spec.has_runtime_env || !env_vars.empty()) {
        ray::RuntimeEnv runtime_env;
        if (spec.has_runtime_env) {
            runtime_env = spec.runtime_env;
        }
        if (!env_vars.empty()) {
            // upstream actor_pool.py 705-707: env_vars.update(runtime_env.extra_env_vars), so the stage's variables
            // win over the pool's (CUDA_VISIBLE_DEVICES).
            std::map<std::string, std::string> merged = env_vars;
            if (runtime_env.Contains("env_vars")) {
                const std::map<std::string, std::string> stage_vars =
                    runtime_env.Get<std::map<std::string, std::string>>("env_vars");
                for (const auto& var : stage_vars) {
                    merged[var.first] = var.second;
                }
            }
            runtime_env.Set("env_vars", merged);
        }
        creator.SetRuntimeEnv(runtime_env);
    }
    return creator.Remote(spec.class_name, spec.config_json, spec.retry_config_json);
}

ActorHandle RayActorRuntime::create_actor(const std::string& worker_id, const std::string& node) {
    return create_actor_with_env(worker_id, node, std::map<std::string, std::string>());
}

ActorHandle RayActorRuntime::create_actor_with_env(const std::string& worker_id, const std::string& node,
                                                   const std::map<std::string, std::string>& env_vars) {
    if (actors_.count(worker_id) != 0) {
        throw std::logic_error("actor " + worker_id + " already exists");
    }
    const std::size_t stage = stage_of_worker(worker_id);
    if (stages_[stage].is_spmd) {
        // An SPMD actor's rank and rendezvous name real nodes: the driver refuses virtual nodes before the run (ray.cc).
        if (cluster_nodes_.empty()) {
            throw std::runtime_error(stages_[stage].pool_name +
                                     " is an SPMD stage, which needs the cluster's real nodes (the virtual nodes given by "
                                     "--num-nodes, --cluster-cpus or --cluster-gpus cannot place its rendezvous)");
        }
        // The pool sets the rendezvous variables of an SPMD actor (actor_pool.py 704-707) and never CUDA_VISIBLE_DEVICES
        // (line 673): the actor sees the GPUs Ray leaves visible, as torchrun's do.
        for (const char* key : {"RANK", "WORLD_SIZE", "LOCAL_RANK", "MASTER_ADDR", "MASTER_PORT"}) {
            if (env_vars.count(key) == 0) {
                throw std::logic_error("SPMD actor " + worker_id + " has no " + key + " environment variable");
            }
        }
        if (env_vars.count("CUDA_VISIBLE_DEVICES") != 0) {
            throw std::logic_error("SPMD actor " + worker_id + " was given CUDA_VISIBLE_DEVICES by the pool");
        }
    }
    if (cluster_nodes_.empty() && !node.empty() && !node_note_printed_) {
        // Virtual nodes: the node names are not Ray nodes, so Ray places the actor (the driver refuses GPU stages here).
        node_note_printed_ = true;
        std::cerr << "curator-ray-api: node placement is not enforced: the cluster nodes are virtual (--num-nodes, "
                     "--cluster-cpus or --cluster-gpus was given), so Ray places each actor (scheduler node '"
                  << node << "' is not a Ray node)\n";
    }
    Actor actor;
    actor.stage = stage;
    actor.generation = 0;
    actor.env_vars = env_vars;
    actor.node = node;
    actor.handle = spawn(stage, worker_id, 0, env_vars, node);
    actors_[worker_id] = actor;
    const ActorHandle handle = new_handle();
    actor_workers_[handle] = worker_id;
    counters_[stage].actors_created += 1;
    return handle;
}

NcclRendevousParams RayActorRuntime::pick_rendezvous(const std::string& node_id,
                                                     const std::set<long long>& used_ports) {
    if (cluster_nodes_.empty()) {
        throw std::runtime_error("cannot pick an SPMD rendezvous port on node " + node_id +
                                 ": the cluster nodes are virtual, so no Ray node can run the pick");
    }
    // The pin proves the node is a Ray node and names its node:<ip> resource (throws otherwise, see node_pin_for).
    const NodePin pin = node_pin_for(cluster_nodes_, node_id);
    std::string ip;
    for (const ClusterNode& node : cluster_nodes_) {
        if (node.node_id == node_id) {
            ip = node.ip;
            break;
        }
    }
    // ray.get(_get_rendevous_params_for_node.options(NodeAffinitySchedulingStrategy(node_id, soft=False)).remote(...))
    // (actor_pool.py 769-775): the pick runs as a task pinned to the node, and its failure is the failure of the call.
    const std::vector<long long> used(used_ports.begin(), used_ports.end());
    long long port = 0;
    try {
        ray::ObjectRef<long long> pick =
            ray::Task(PickRendezvousPort).SetResource(pin.resource, pin.amount).Remote(used);
        port = *ray::Get(pick);
    } catch (const std::exception& error) {
        throw std::runtime_error("cannot pick the SPMD rendezvous port on node " + node_id + ": " +
                                 printable(error.what()));
    } catch (...) {
        throw std::runtime_error("cannot pick the SPMD rendezvous port on node " + node_id + ": unknown error");
    }
    if (used_ports.count(port) != 0) {
        throw std::runtime_error("the SPMD rendezvous port " + std::to_string(port) + " on node " + node_id +
                                 " is already in use");
    }
    NcclRendevousParams params;
    params.master_addr = ip;  // the node's address (ray.util.get_node_ip_address, actor_pool.py line 386)
    params.master_port = port;
    return params;
}

void RayActorRuntime::replace_actor(const std::string& worker_id) {
    Actor& actor = actors_.at(worker_id);
    actor.handle.Kill();
    actor.generation += 1;
    actor.handle = spawn(actor.stage, worker_id, actor.generation, actor.env_vars, actor.node);
    counters_[actor.stage].actor_restarts += 1;
}

ObjectHandle RayActorRuntime::setup_on_node(ActorHandle actor) {
    const std::string& worker_id = actor_workers_.at(actor);
    Actor& state = actors_.at(worker_id);
    Call call;
    call.is_init = true;
    call.stage = state.stage;
    call.worker_id = worker_id;
    call.generation = state.generation;
    call.submitted_s = now();
    call.ref = state.handle.Task(&StageActor::Init).Remote();
    const ObjectHandle handle = new_handle();
    calls_[handle] = std::move(call);
    return handle;
}

ObjectHandle RayActorRuntime::setup(ActorHandle actor) {
    // StageActor::Init builds and sets up the stage once; a second call returns at once.
    return setup_on_node(actor);
}

void RayActorRuntime::get_setup(ObjectHandle setup_ref) {
    Call& call = calls_.at(setup_ref);
    while (!call.done) {
        refresh({setup_ref});
        if (!calls_.at(setup_ref).done) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
    }
    const std::string result = calls_.at(setup_ref).result;
    calls_.erase(setup_ref);
    if (has_prefix(result, "ERR\n")) {
        throw std::runtime_error("stage setup failed: " + result.substr(4));
    }
}

ObjectHandle RayActorRuntime::submit_chunk(Task* task, const std::string& worker_id, std::size_t stage,
                                           std::string input, std::vector<std::size_t> key) {
    Actor& actor = actors_.at(worker_id);
    Call call;
    call.stage = stage;
    call.worker_id = worker_id;
    call.key = std::move(key);
    call.generation = actor.generation;
    call.submitted_s = now();
    call.input = std::move(input);
    call.ref = actor.handle.Task(&StageActor::ProcessBatch).Remote(call.input);
    const ObjectHandle handle = new_handle();
    calls_[handle] = std::move(call);
    task->calls.push_back(handle);
    counters_[stage].calls += 1;
    return handle;
}

ObjectHandle RayActorRuntime::process_data(const std::string& worker_id,
                                           const std::vector<ObjectHandle>& data_refs) {
    if (actors_.count(worker_id) == 0) {
        throw std::logic_error("process_data on unknown actor " + worker_id);
    }
    const std::size_t stage = actors_.at(worker_id).stage;
    const RayStageActorSpec& spec = stages_[stage];
    Task task;
    task.stage = stage;
    task.worker_id = worker_id;
    task.inputs = data_refs;
    task.started_s = now();
    counters_[stage].tasks += 1;

    if (spec.barrier) {
        // The whole input in one call, in input order (the ExactDuplicates barrier keeps the first record).
        std::vector<ObjectHandle> ordered = data_refs;
        std::stable_sort(ordered.begin(), ordered.end(), [this](ObjectHandle a, ObjectHandle b) {
            return key_less(samples_.at(a).key, samples_.at(b).key);
        });
        std::string joined;
        for (ObjectHandle ref : ordered) {
            const std::string& text = samples_.at(ref).text;
            joined += text;
            if (!text.empty() && text.back() != '\n') {
                joined.push_back('\n');
            }
        }
        submit_chunk(&task, worker_id, stage, std::move(joined), std::vector<std::size_t>(1, 0));
    } else {
        for (ObjectHandle ref : data_refs) {
            const Sample& sample = samples_.at(ref);
            const std::vector<std::string> chunks = split_jsonl_batches(sample.text, spec.batch_size);
            for (std::size_t j = 0; j < chunks.size(); ++j) {
                std::vector<std::size_t> key = sample.key;
                key.push_back(j);
                submit_chunk(&task, worker_id, stage, chunks[j], std::move(key));
            }
        }
    }
    const ObjectHandle handle = new_handle();
    tasks_[handle] = std::move(task);
    return handle;
}

bool RayActorRuntime::cancel_task(const std::string& /*worker_id*/, const std::vector<ObjectHandle>& /*data_refs*/) {
    // The stage actor has no cancel method, and work stealing is off by default: nothing is removed.
    return false;
}

void RayActorRuntime::cancel_object(const std::vector<ObjectHandle>& /*object_refs*/) {
    // ray.cancel is not in the Ray C++ API. The pools call this only when work stealing is on, so it is a no-op.
}

std::vector<ObjectHandle> RayActorRuntime::pending_calls(const std::vector<ObjectHandle>& call_handles) const {
    std::vector<ObjectHandle> pending;
    for (ObjectHandle handle : call_handles) {
        if (!calls_.at(handle).done) {
            pending.push_back(handle);
        }
    }
    return pending;
}

void RayActorRuntime::refresh(const std::vector<ObjectHandle>& call_handles) {
    const std::vector<ObjectHandle> pending = pending_calls(call_handles);
    if (pending.empty()) {
        return;
    }
    std::vector<ray::ObjectRef<std::string>> refs;
    refs.reserve(pending.size());
    for (ObjectHandle handle : pending) {
        refs.push_back(calls_.at(handle).ref);
    }
    const auto waited = ray::Wait(refs, static_cast<int>(refs.size()), 0);
    std::set<std::string> ready;
    for (const auto& ref : waited.ready) {
        ready.insert(ref.ID());
    }
    const double current = now();
    for (ObjectHandle handle : pending) {
        const Call& call = calls_.at(handle);
        if (ready.count(call.ref.ID()) != 0) {
            finish_call(handle);
        } else if (current - call.submitted_s > stall_timeout_s_) {
            lose_call(handle, LossKind::kStalled, "no result within the stall timeout");
        }
    }
}

void RayActorRuntime::finish_call(ObjectHandle call_handle) {
    Call& call = calls_.at(call_handle);
    std::shared_ptr<std::string> value;
    try {
        value = call.ref.Get();
    } catch (const ray::internal::RayActorException& error) {
        // The Python RayActorError: the actor process died (or was killed) before it returned.
        lose_call(call_handle, LossKind::kActorDied, printable(error.what()));
        return;
    } catch (const std::exception& error) {
        lose_call(call_handle, LossKind::kError, printable(error.what()));
        return;
    } catch (...) {
        lose_call(call_handle, LossKind::kError, "unknown error");
        return;
    }
    const std::string text = value ? *value : std::string();
    if (call.is_init) {
        // Init returns "" on success and the error message otherwise.
        call.result = text.empty() ? std::string() : "ERR\n" + text;
    } else {
        call.result = text;
    }
    call.done = true;
    // The chunk is not needed once its result is in.
    call.input.clear();
    call.input.shrink_to_fit();
}

void RayActorRuntime::lose_call(ObjectHandle call_handle, LossKind kind, const std::string& detail) {
    Call& call = calls_.at(call_handle);
    counters_[call.stage].lost_calls += 1;
    if (call.is_init) {
        // A setup lost to its actor is a setup failure under both policies (upstream actor_pool.py 837-881).
        call.done = true;
        call.result = "ERR\nstage setup did not finish (" + detail + ")";
        std::cerr << "curator-ray-api: " << stages_[call.stage].pool_name << " setup lost its actor (" << detail
                  << ")\n";
        return;
    }
    if (actor_death_ == ActorDeathPolicy::kFail) {
        // Upstream (actor_pool.py 1422-1460, _process_completed_task): ray.get raises, the error leaves update()
        // (streaming.py 674) and the pipeline fails. The message names the stage pool and the actor (worker id).
        std::ostringstream message;
        message << stages_[call.stage].pool_name << ": actor " << call.worker_id;
        switch (kind) {
            case LossKind::kActorDied:
                message << " died during process_data (RayActorError); the upstream pipeline fails here";
                break;
            case LossKind::kStalled:
                message << " has no result within the stall timeout (" << stall_timeout_s_
                        << " s) during process_data; the run fails here (--actor-death retry resubmits instead)";
                break;
            case LossKind::kError:
                message << " failed during process_data (" << detail << "); the upstream pipeline fails here";
                break;
        }
        throw std::runtime_error(message.str());
    }
    // kRetry (non-upstream, --actor-death retry): resubmit the call, as the port did before the policy existed.
    if (call.attempts >= kMaxCallRetries) {
        call.done = true;
        call.result = "ERR\nbatch lost its actor (" + detail + ") with no retries left";
        call.input.clear();
        std::cerr << "curator-ray-api: " << stages_[call.stage].pool_name << " batch lost its actor (" << detail
                  << ") with no retries left\n";
        return;
    }
    std::cerr << "curator-ray-api: " << stages_[call.stage].pool_name << " batch lost its actor (" << detail
              << "), resubmitting (attempt " << call.attempts + 2 << ")\n";
    // Replace the actor unless an earlier loss of this worker already did.
    if (actors_.count(call.worker_id) == 0) {
        // The pool deleted the worker: its calls are abandoned, not resubmitted.
        call.done = true;
        call.result = "ERR\nthe worker was deleted";
        call.input.clear();
        return;
    }
    if (actors_.at(call.worker_id).generation == call.generation) {
        replace_actor(call.worker_id);
    }
    Actor& actor = actors_.at(call.worker_id);
    call.attempts += 1;
    call.generation = actor.generation;
    call.submitted_s = now();
    call.ref = actor.handle.Task(&StageActor::ProcessBatch).Remote(call.input);
    counters_[call.stage].calls += 1;
}

bool RayActorRuntime::task_done(const Task& task) const {
    for (ObjectHandle handle : task.calls) {
        if (!calls_.at(handle).done) {
            return false;
        }
    }
    return true;
}

std::vector<ObjectHandle> RayActorRuntime::wait_ready(const std::vector<ObjectHandle>& object_refs) {
    std::vector<ObjectHandle> calls;
    for (ObjectHandle handle : object_refs) {
        const auto task = tasks_.find(handle);
        if (task != tasks_.end()) {
            for (ObjectHandle call : task->second.calls) {
                calls.push_back(call);
            }
        } else if (calls_.count(handle) != 0) {
            calls.push_back(handle);
        } else {
            throw std::invalid_argument("wait_ready on an unknown reference");
        }
    }
    refresh(calls);
    std::vector<ObjectHandle> ready;
    for (ObjectHandle handle : object_refs) {
        const auto task = tasks_.find(handle);
        const bool done = task != tasks_.end() ? task_done(task->second) : calls_.at(handle).done;
        if (done) {
            ready.push_back(handle);
        }
    }
    return ready;
}

TaskResult RayActorRuntime::get_result(ObjectHandle dynamic_ref) {
    Task& task = tasks_.at(dynamic_ref);
    while (!task_done(task)) {
        refresh(pending_calls(task.calls));
        if (!task_done(task)) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
    }
    const RayStageActorSpec& spec = stages_[task.stage];
    const std::size_t stage = task.stage;
    const double started_s = task.started_s;
    TaskResult result;
    bool restart = false;
    for (ObjectHandle call_handle : task.calls) {
        const Call& call = calls_.at(call_handle);
        if (has_prefix(call.result, "OK\n")) {
            const std::string text = call.result.substr(3);
            // An empty output carries no records and no columns, as in the actor-pool path.
            if (!text.empty()) {
                result.out_data.push_back(put_sample(call.key, text));
            }
            counters_[stage].outputs += 1;
        } else if (has_prefix(call.result, "ERRRESTART\n") || has_prefix(call.result, "ERR\n")) {
            const bool is_restart = has_prefix(call.result, "ERRRESTART\n");
            const std::string message = call.result.substr(is_restart ? 11 : 4);
            if (!spec.ignore_failures) {
                throw std::runtime_error(spec.pool_name + ": batch failed: " + message);
            }
            counters_[stage].failures += 1;
            std::cerr << "curator-ray-api: " << spec.pool_name << " batch failed"
                      << (is_restart ? ", restarting worker" : "") << ": " << message << "\n";
            if (is_restart) {
                restart = true;
                counters_[stage].worker_restarts += 1;
            }
        } else {
            throw std::logic_error(spec.pool_name + ": unexpected call result");
        }
    }
    for (ObjectHandle call_handle : task.calls) {
        calls_.erase(call_handle);
    }
    for (ObjectHandle input : task.inputs) {
        samples_.erase(input);
    }
    tasks_.erase(dynamic_ref);

    TaskResultMetadata metadata;
    metadata.timing.process_start_time_s = started_s;
    metadata.timing.process_end_time_s = now();
    metadata.num_returns = result.out_data.size();
    metadata.failure_info.should_process_further = !result.out_data.empty();
    metadata.failure_info.should_restart_worker = restart;
    result.metadata = metadata;
    return result;
}

void RayActorRuntime::kill(const std::string& worker_id) {
    const auto it = actors_.find(worker_id);
    if (it != actors_.end()) {
        it->second.handle.Kill();
        for (auto handle = actor_workers_.begin(); handle != actor_workers_.end();) {
            if (handle->second == worker_id) {
                handle = actor_workers_.erase(handle);
            } else {
                ++handle;
            }
        }
        actors_.erase(it);
    }
    // The pool re-queues the tasks that were on this worker, so their calls are never read again.
    for (auto& entry : calls_) {
        if (!entry.second.done && entry.second.worker_id == worker_id) {
            entry.second.done = true;
            entry.second.result = "ERR\nthe worker was deleted";
            entry.second.input.clear();
        }
    }
}

}  // namespace curator
