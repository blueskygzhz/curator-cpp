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
    // Serving inputs go into the object store when the input file is taken (the loop's partition inputs use
    // register_input instead); the driver keeps only the ref, as it does for stage outputs.
    if (!key.empty()) {
        pending_by_root_[key.front()] += 1;
    }
    samples_[handle] = Sample{std::move(key), ray::Put(std::move(text)), nullptr};
    return handle;
}

ObjectHandle RayActorRuntime::register_input(std::vector<std::size_t> key, std::function<std::string()> load) {
    const ObjectHandle handle = new_handle();
    if (!key.empty()) {
        pending_by_root_[key.front()] += 1;
    }
    samples_[handle] = Sample{std::move(key), ray::ObjectRef<std::string>(), std::move(load)};
    return handle;
}

void RayActorRuntime::materialize_input(ObjectHandle handle) {
    Sample& sample = samples_.at(handle);
    if (!sample.load) {
        return;
    }
    // Upstream: ray.put(x) when the first stage takes the task (streaming.py 782). If load throws, the sample stays
    // registered and the exception leaves the run.
    std::string text = sample.load();
    sample.ref = ray::Put(std::move(text));
    sample.load = nullptr;
}

bool RayActorRuntime::root_finished(std::size_t root) const {
    const auto it = pending_by_root_.find(root);
    return it == pending_by_root_.end() || it->second == 0;
}

bool RayActorRuntime::root_failed(std::size_t root) const { return failed_roots_.count(root) != 0; }

std::vector<ObjectHandle> RayActorRuntime::root_outputs(std::size_t root) const {
    const auto it = outputs_by_root_.find(root);
    if (it == outputs_by_root_.end()) {
        return std::vector<ObjectHandle>();
    }
    std::vector<ObjectHandle> handles = it->second;
    std::stable_sort(handles.begin(), handles.end(), [this](ObjectHandle a, ObjectHandle b) {
        return key_less(samples_.at(a).key, samples_.at(b).key);
    });
    return handles;
}

std::string RayActorRuntime::sample_text(ObjectHandle handle) const {
    // Reads the payload: only the sink (final output / serving result) calls this on stage outputs. The stored
    // text of a stage output carries its status prefix ("OK\n"), which is stripped here; initial inputs are raw.
    const Sample& sample = samples_.at(handle);
    if (sample.load) {
        throw std::logic_error("sample_text: the input has not been read into the object store yet");
    }
    const std::string value = *sample.ref.Get();
    return has_prefix(value, "OK\n") ? value.substr(3) : value;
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
                                           std::vector<ray::ObjectRef<std::string>> input_refs,
                                           std::vector<std::size_t> key,
                                           std::vector<std::vector<std::size_t>> input_keys) {
    Actor& actor = actors_.at(worker_id);
    Call call;
    call.stage = stage;
    call.worker_id = worker_id;
    call.key = std::move(key);
    call.input_keys = std::move(input_keys);
    call.generation = actor.generation;
    call.submitted_s = now();
    call.input_refs = std::move(input_refs);
    issue_call(call);
    const ObjectHandle handle = new_handle();
    calls_[handle] = std::move(call);
    task->calls.push_back(handle);
    counters_[stage].calls += 1;
    return handle;
}

void RayActorRuntime::issue_call(Call& call) {
    // The call of one batch: N upstream refs as N top-level ObjectRef arguments (upstream TaskData.data_refs).
    // Each upstream output is passed by reference, so its value moves producer->worker without the driver.
    Actor& actor = actors_.at(call.worker_id);
    const std::size_t n = call.input_refs.size();
    switch (n) {
        case 1:
            call.ref = actor.handle.Task(&StageActor::ProcessBatch).Remote(call.input_refs[0]);
            break;
        case 2:
            call.ref = actor.handle.Task(&StageActor::ProcessBatch2).Remote(call.input_refs[0], call.input_refs[1]);
            break;
        case 3:
            call.ref = actor.handle.Task(&StageActor::ProcessBatch3)
                           .Remote(call.input_refs[0], call.input_refs[1], call.input_refs[2]);
            break;
        case 4:
            call.ref = actor.handle.Task(&StageActor::ProcessBatch4)
                           .Remote(call.input_refs[0], call.input_refs[1], call.input_refs[2], call.input_refs[3]);
            break;
        case 5:
            call.ref = actor.handle.Task(&StageActor::ProcessBatch5)
                           .Remote(call.input_refs[0], call.input_refs[1], call.input_refs[2], call.input_refs[3],
                                   call.input_refs[4]);
            break;
        case 6:
            call.ref = actor.handle.Task(&StageActor::ProcessBatch6)
                           .Remote(call.input_refs[0], call.input_refs[1], call.input_refs[2], call.input_refs[3],
                                   call.input_refs[4], call.input_refs[5]);
            break;
        case 7:
            call.ref = actor.handle.Task(&StageActor::ProcessBatch7)
                           .Remote(call.input_refs[0], call.input_refs[1], call.input_refs[2], call.input_refs[3],
                                   call.input_refs[4], call.input_refs[5], call.input_refs[6]);
            break;
        case 8:
            call.ref = actor.handle.Task(&StageActor::ProcessBatch8)
                           .Remote(call.input_refs[0], call.input_refs[1], call.input_refs[2], call.input_refs[3],
                                   call.input_refs[4], call.input_refs[5], call.input_refs[6], call.input_refs[7]);
            break;
        case 9:
            call.ref = actor.handle.Task(&StageActor::ProcessBatch9)
                           .Remote(call.input_refs[0], call.input_refs[1], call.input_refs[2], call.input_refs[3],
                                   call.input_refs[4], call.input_refs[5], call.input_refs[6], call.input_refs[7],
                                   call.input_refs[8]);
            break;
        case 10:
            call.ref = actor.handle.Task(&StageActor::ProcessBatch10)
                           .Remote(call.input_refs[0], call.input_refs[1], call.input_refs[2], call.input_refs[3],
                                   call.input_refs[4], call.input_refs[5], call.input_refs[6], call.input_refs[7],
                                   call.input_refs[8], call.input_refs[9]);
            break;
        case 11:
            call.ref = actor.handle.Task(&StageActor::ProcessBatch11)
                           .Remote(call.input_refs[0], call.input_refs[1], call.input_refs[2], call.input_refs[3],
                                   call.input_refs[4], call.input_refs[5], call.input_refs[6], call.input_refs[7],
                                   call.input_refs[8], call.input_refs[9], call.input_refs[10]);
            break;
        case 12:
            call.ref = actor.handle.Task(&StageActor::ProcessBatch12)
                           .Remote(call.input_refs[0], call.input_refs[1], call.input_refs[2], call.input_refs[3],
                                   call.input_refs[4], call.input_refs[5], call.input_refs[6], call.input_refs[7],
                                   call.input_refs[8], call.input_refs[9], call.input_refs[10], call.input_refs[11]);
            break;
        case 13:
            call.ref = actor.handle.Task(&StageActor::ProcessBatch13)
                           .Remote(call.input_refs[0], call.input_refs[1], call.input_refs[2], call.input_refs[3],
                                   call.input_refs[4], call.input_refs[5], call.input_refs[6], call.input_refs[7],
                                   call.input_refs[8], call.input_refs[9], call.input_refs[10], call.input_refs[11],
                                   call.input_refs[12]);
            break;
        case 14:
            call.ref = actor.handle.Task(&StageActor::ProcessBatch14)
                           .Remote(call.input_refs[0], call.input_refs[1], call.input_refs[2], call.input_refs[3],
                                   call.input_refs[4], call.input_refs[5], call.input_refs[6], call.input_refs[7],
                                   call.input_refs[8], call.input_refs[9], call.input_refs[10], call.input_refs[11],
                                   call.input_refs[12], call.input_refs[13]);
            break;
        case 15:
            call.ref = actor.handle.Task(&StageActor::ProcessBatch15)
                           .Remote(call.input_refs[0], call.input_refs[1], call.input_refs[2], call.input_refs[3],
                                   call.input_refs[4], call.input_refs[5], call.input_refs[6], call.input_refs[7],
                                   call.input_refs[8], call.input_refs[9], call.input_refs[10], call.input_refs[11],
                                   call.input_refs[12], call.input_refs[13], call.input_refs[14]);
            break;
        case 16:
            call.ref = actor.handle.Task(&StageActor::ProcessBatch16)
                           .Remote(call.input_refs[0], call.input_refs[1], call.input_refs[2], call.input_refs[3],
                                   call.input_refs[4], call.input_refs[5], call.input_refs[6], call.input_refs[7],
                                   call.input_refs[8], call.input_refs[9], call.input_refs[10], call.input_refs[11],
                                   call.input_refs[12], call.input_refs[13], call.input_refs[14], call.input_refs[15]);
            break;
        default:
            throw std::runtime_error(stages_[call.stage].pool_name + ": a call takes " + std::to_string(n) +
                                     " upstream refs, but the Ray C++ API supports at most " +
                                     std::to_string(StageActor::kMaxBatchArity) +
                                     " ref arguments (lower the stage's batch_size)");
    }
    call.status_issued = false;
    call.submitted_s = now();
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
        // Barrier stages are the one place the driver still reads payloads: it merges the whole input in
        // input order and puts it back as one value (documented deviation of the near-alignment).
        std::vector<ObjectHandle> ordered = data_refs;
        std::stable_sort(ordered.begin(), ordered.end(), [this](ObjectHandle a, ObjectHandle b) {
            return key_less(samples_.at(a).key, samples_.at(b).key);
        });
        std::string joined;
        for (ObjectHandle ref : ordered) {
            std::string text = sample_text(ref);
            joined += text;
            if (!text.empty() && text.back() != '\n') {
                joined.push_back('\n');
            }
        }
        std::vector<ray::ObjectRef<std::string>> merged{ray::Put(std::move(joined))};
        submit_chunk(&task, worker_id, stage, std::move(merged), std::vector<std::size_t>(1, 0));
    } else {
        // One call per task: the task's N upstream refs (N = the loop's stage_batch_size = plan.batch_size),
        // passed by reference. A single input's output key extends its key by {0}. For N > 1 each input task is
        // processed separately (upstream's default process_batch), so output j of input i keeps key
        // input_keys[i] + {0}; the runtime records each output under its own input's key.
        std::vector<ray::ObjectRef<std::string>> input_refs;
        input_refs.reserve(data_refs.size());
        std::vector<std::vector<std::size_t>> input_keys;
        input_keys.reserve(data_refs.size());
        for (ObjectHandle ref : data_refs) {
            input_refs.push_back(samples_.at(ref).ref);
            input_keys.push_back(samples_.at(ref).key);
        }
        std::vector<std::size_t> key = input_keys.front();
        key.push_back(0);
        submit_chunk(&task, worker_id, stage, std::move(input_refs), std::move(key), std::move(input_keys));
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
    const double current = now();
    std::vector<ObjectHandle> data_ready;
    std::vector<ray::ObjectRef<std::string>> status_refs;
    std::vector<ObjectHandle> status_calls;
    for (ObjectHandle handle : pending) {
        Call& call = calls_.at(handle);
        if (call.is_init) {
            data_ready.push_back(handle);
            continue;
        }
        if (call.status_issued) {
            status_refs.push_back(call.status_ref);
            status_calls.push_back(handle);
            continue;
        }
        const auto waited = ray::Wait(std::vector<ray::ObjectRef<std::string>>{call.ref}, 1, 0);
        if (!waited.ready.empty()) {
            data_ready.push_back(handle);
        } else if (current - call.submitted_s > stall_timeout_s_) {
            lose_call(handle, LossKind::kStalled, "no result within the stall timeout");
        }
    }
    for (ObjectHandle handle : data_ready) {
        finish_call(handle);
    }
    if (!status_refs.empty()) {
        std::set<std::string> ready;
        for (const auto& ref : ray::Wait(status_refs, static_cast<int>(status_refs.size()), 0).ready) {
            ready.insert(ref.ID());
        }
        for (std::size_t i = 0; i < status_calls.size(); ++i) {
            Call& call = calls_.at(status_calls[i]);
            if (ready.count(call.status_ref.ID()) == 0) {
                if (current - call.submitted_s > stall_timeout_s_) {
                    lose_call(status_calls[i], LossKind::kStalled, "no status within the stall timeout");
                }
                continue;
            }
            try {
                call.result = *call.status_ref.Get();
                call.done = true;
            } catch (const ray::internal::RayActorException& error) {
                lose_call(status_calls[i], LossKind::kActorDied, printable(error.what()));
            } catch (const std::exception& error) {
                lose_call(status_calls[i], LossKind::kError, printable(error.what()));
            }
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
        call.done = true;
        return;
    }
    if (call.input_refs.size() > 1) {
        // N > 1: the actor processed each input task separately and returns the per-task outputs framed
        // ("OKM\n<count>\n<len>\n<payload>..."), or one failure marker for the whole call.
        if (has_prefix(text, "OKM\n")) {
            std::size_t pos = 4;
            const std::size_t newline = text.find('\n', pos);
            if (newline == std::string::npos) {
                lose_call(call_handle, LossKind::kError, "malformed multi-output result");
                return;
            }
            const std::size_t count = static_cast<std::size_t>(std::strtoull(text.substr(pos, newline - pos).c_str(),
                                                                              nullptr, 10));
            pos = newline + 1;
            std::vector<std::string> payloads;
            payloads.reserve(count);
            bool malformed = false;
            for (std::size_t i = 0; i < count; ++i) {
                const std::size_t length_end = text.find('\n', pos);
                if (length_end == std::string::npos) {
                    malformed = true;
                    break;
                }
                const std::size_t length =
                    static_cast<std::size_t>(std::strtoull(text.substr(pos, length_end - pos).c_str(), nullptr, 10));
                pos = length_end + 1;
                if (pos + length > text.size()) {
                    malformed = true;
                    break;
                }
                payloads.push_back(text.substr(pos, length));
                pos += length;
            }
            if (malformed || payloads.size() != count) {
                lose_call(call_handle, LossKind::kError, "malformed multi-output result");
                return;
            }
            call.multi_outputs = std::move(payloads);
            call.result = "OK\n";
            call.done = true;
            return;
        }
        call.result = text;
        call.done = true;
        return;
    }
    // The output object is ready in the object store. Ask the producer actor for its small status (it reads
    // its local copy; no payload moves to the driver). If that actor no longer exists, the call is lost.
    const auto actor_it = actors_.find(call.worker_id);
    if (actor_it == actors_.end() || actor_it->second.generation != call.generation) {
        lose_call(call_handle, LossKind::kActorDied, "the actor that produced the output no longer exists");
        return;
    }
    try {
        call.status_ref = actor_it->second.handle.Task(&StageActor::StatusOf).Remote(call.ref);
    } catch (const std::exception& error) {
        lose_call(call_handle, LossKind::kError, printable(error.what()));
        return;
    }
    call.status_issued = true;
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
        return;
    }
    if (actors_.at(call.worker_id).generation == call.generation) {
        replace_actor(call.worker_id);
    }
    Actor& actor = actors_.at(call.worker_id);
    call.attempts += 1;
    call.generation = actor.generation;
    // Resubmitted with the same upstream refs (upstream requeues the task's refs, never a copy of the data).
    issue_call(call);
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
            if (!call.multi_outputs.empty()) {
                // N > 1: one output per input task, each keeping its own input's ordering key and root.
                for (std::size_t i = 0; i < call.multi_outputs.size() && i < call.input_keys.size(); ++i) {
                    const std::string& payload = call.multi_outputs[i];
                    if (payload.empty()) {
                        // Filtered out (upstream NoneTask): no output sample, the input's slot is consumed.
                        continue;
                    }
                    const ObjectHandle handle = new_handle();
                    std::vector<std::size_t> key = call.input_keys[i];
                    key.push_back(0);
                    samples_[handle] = Sample{key, ray::Put(std::string("OK\n") + payload), nullptr};
                    if (stage + 1 < stages_.size()) {
                        pending_by_root_[key.front()] += 1;
                    } else {
                        outputs_by_root_[key.front()].push_back(handle);
                    }
                    result.out_data.push_back(handle);
                }
                counters_[stage].outputs += 1;
                continue;
            }
            // StatusOf reports "OK\n<payload size>"; the payload itself stays in the object store, and the
            // sample is the call's output ref. An empty output carries no records and no columns, as in the
            // actor-pool path, so it produces no sample.
            const std::string size_text = call.result.substr(3);
            if (!size_text.empty() && size_text != "0") {
                const ObjectHandle handle = new_handle();
                samples_[handle] = Sample{call.key, call.ref};
                if (stage + 1 < stages_.size()) {
                    pending_by_root_[call.key.front()] += 1;
                } else {
                    outputs_by_root_[call.key.front()].push_back(handle);
                }
                result.out_data.push_back(handle);
            }
            counters_[stage].outputs += 1;
        } else if (has_prefix(call.result, "ERRRESTART\n") || has_prefix(call.result, "ERR\n")) {
            const bool is_restart = has_prefix(call.result, "ERRRESTART\n");
            const std::string message = call.result.substr(is_restart ? 11 : 4);
            if (!spec.ignore_failures) {
                throw std::runtime_error(spec.pool_name + ": batch failed: " + message);
            }
            failed_roots_.insert(call.key.front());
            for (const auto& input_key : call.input_keys) {
                if (!input_key.empty()) {
                    failed_roots_.insert(input_key.front());
                }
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
        const auto sample = samples_.find(input);
        if (sample != samples_.end()) {
            const std::size_t root = sample->second.key.front();
            auto pending = pending_by_root_.find(root);
            if (pending != pending_by_root_.end() && pending->second > 0) {
                pending->second -= 1;
            }
            samples_.erase(sample);
        }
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
            entry.second.input_refs.clear();
        }
    }
}

}  // namespace curator
