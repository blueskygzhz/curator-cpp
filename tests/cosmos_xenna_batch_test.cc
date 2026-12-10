// Tests for the C++ port of the BATCH mode of upstream cosmos-xenna 0.2.0 (batch.py run_pipeline, lines 87-166; see
// batch.h). Two parts:
//
//  1. A stage-by-stage and round-by-round replay of tests/fixtures/cosmos_batch_fixture.txt, generated from the upstream
//     run_pipeline by tools/fixtures/cosmos_batch/gen_fixture.py. The fixture has one "scenario" line per run, then for
//     each stage a "stage <i> start" line, one "r=" line per round and a "stage <i> end" line, and an "end" line. The
//     replay parses the scenario line, rebuilds it from the parsed values and requires the same text. It then runs
//     run_pipeline, and each line the hooks produce is compared with the next fixture line byte for byte. Between the
//     lines the simulated world advances the same way the generator does: the clock moves by one round, and the fake Ray
//     side starts and finishes calls.
//  2. Deterministic checks for the error paths and the result contract (outputs are returned only when asked for).
//
// Usage: curator-cosmos-xenna-batch-tests <path to cosmos_batch_fixture.txt>

#include "curator/third_party/cosmos_xenna/pipelines/private/batch.h"

#include <algorithm>
#include <cerrno>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <deque>
#include <fstream>
#include <functional>
#include <iostream>
#include <map>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace {

namespace sc = curator::cosmos_xenna::scheduling;
namespace sp = curator::cosmos_xenna::pipelines::private_;
namespace st = curator::cosmos_xenna::pipelines::streaming;
namespace bt = curator::cosmos_xenna::pipelines::batch;
namespace rt = curator::cosmos_xenna::ray_utils;

// The fixture has 60 scenarios. Fewer would mean a truncated file.
constexpr std::size_t kMinScenarios = 40;
constexpr std::size_t kMaxReportedMismatches = 5;
constexpr long long kMaxRounds = 6000;

int g_failures = 0;

void check(bool condition, const std::string& what) {
    if (!condition) {
        ++g_failures;
        std::cerr << "check failed: " << what << "\n";
    }
}

// ---------------------------------------------------------------------------
// Text helpers
// ---------------------------------------------------------------------------

std::vector<std::string> split(const std::string& text, char sep) {
    std::vector<std::string> out;
    std::string current;
    for (char c : text) {
        if (c == sep) {
            out.push_back(current);
            current.clear();
        } else {
            current.push_back(c);
        }
    }
    out.push_back(current);
    return out;
}

std::vector<std::string> split_ws(const std::string& text) {
    std::vector<std::string> out;
    std::string current;
    for (char c : text) {
        if (c == ' ') {
            if (!current.empty()) {
                out.push_back(current);
                current.clear();
            }
        } else {
            current.push_back(c);
        }
    }
    if (!current.empty()) {
        out.push_back(current);
    }
    return out;
}

long long parse_int(const std::string& text) {
    if (text.empty()) {
        throw std::runtime_error("empty integer");
    }
    errno = 0;
    char* end = nullptr;
    const long long value = std::strtoll(text.c_str(), &end, 10);
    if (end == text.c_str() || *end != '\0' || errno == ERANGE) {
        throw std::runtime_error("bad integer: " + text);
    }
    return value;
}

std::string join_ints(const std::vector<long long>& values, const char* sep) {
    std::string out;
    for (std::size_t i = 0; i < values.size(); ++i) {
        if (i != 0) {
            out += sep;
        }
        out += std::to_string(values[i]);
    }
    return out;
}

// The ids of a list of references, comma-separated, or "-" for none (gen_fixture.py fmt_ids).
std::string fmt_ids(const std::vector<rt::ObjectHandle>& refs) {
    if (refs.empty()) {
        return "-";
    }
    std::string out;
    for (std::size_t i = 0; i < refs.size(); ++i) {
        if (i != 0) {
            out += ",";
        }
        out += std::to_string(refs[i]);
    }
    return out;
}

// Tasks as the fixture writes them: each task's ids, tasks separated by '|', "-" for none (gen_fixture.py fmt_groups).
std::string fmt_groups(const std::vector<st::Task>& tasks) {
    if (tasks.empty()) {
        return "-";
    }
    std::string out;
    for (std::size_t i = 0; i < tasks.size(); ++i) {
        if (i != 0) {
            out += "|";
        }
        out += fmt_ids(tasks[i].task_data);
    }
    return out;
}

// A "-" in a fixture list is -1 here: the stage does not set that field.
std::vector<long long> parse_list(const std::string& text) {
    std::vector<long long> out;
    if (text.empty()) {
        return out;
    }
    for (const std::string& item : split(text, ',')) {
        out.push_back(item == "-" ? -1 : parse_int(item));
    }
    return out;
}

std::string format_optional_list(const std::vector<long long>& values) {
    std::string out;
    for (std::size_t i = 0; i < values.size(); ++i) {
        if (i != 0) {
            out += ",";
        }
        out += values[i] < 0 ? "-" : std::to_string(values[i]);
    }
    return out;
}

// ---------------------------------------------------------------------------
// Scenario line: "scenario <index> key=value ..." (see gen_fixture.py)
// ---------------------------------------------------------------------------

struct Scenario {
    long long index = 0;
    long long node_cpus = 0;
    long long input = 0;
    std::vector<long long> batch;
    std::vector<long long> slots;
    std::vector<long long> workers;   // -1 for '-': the stage asks by num_workers_per_node
    std::vector<long long> per_node;  // tenths; -1 for '-': the stage asks by num_workers
    std::vector<long long> cpus10;
    long long return_last = 0;
    long long latency = 0;
    long long dt_ms = 0;
    long long steal = 0;
    long long poll = 0;
    long long lifetime_m = 0;
    long long restart_m = 0;
};

Scenario parse_scenario(const std::string& line) {
    const std::vector<std::string> tokens = split_ws(line);
    if (tokens.size() < 2 || tokens[0] != "scenario") {
        throw std::runtime_error("not a scenario line: " + line);
    }
    std::map<std::string, std::string> fields;
    for (std::size_t i = 2; i < tokens.size(); ++i) {
        const std::size_t eq = tokens[i].find('=');
        if (eq == std::string::npos) {
            throw std::runtime_error("bad field: " + tokens[i]);
        }
        fields[tokens[i].substr(0, eq)] = tokens[i].substr(eq + 1);
    }
    auto field = [&fields](const char* key) -> const std::string& {
        const std::map<std::string, std::string>::const_iterator it = fields.find(key);
        if (it == fields.end()) {
            throw std::runtime_error(std::string("missing field ") + key);
        }
        return it->second;
    };
    Scenario s;
    s.index = parse_int(tokens[1]);
    s.node_cpus = parse_int(field("nodecpus"));
    s.input = parse_int(field("input"));
    s.batch = parse_list(field("batch"));
    s.slots = parse_list(field("slots"));
    s.workers = parse_list(field("workers"));
    s.per_node = parse_list(field("pernode10"));
    s.cpus10 = parse_list(field("cpus10"));
    s.return_last = parse_int(field("return_last"));
    s.latency = parse_int(field("latency"));
    s.dt_ms = parse_int(field("dt_ms"));
    s.steal = parse_int(field("steal"));
    s.poll = parse_int(field("poll"));
    s.lifetime_m = parse_int(field("lifetime_m"));
    s.restart_m = parse_int(field("restart_m"));
    if (s.batch.size() != s.slots.size() || s.batch.size() != s.workers.size() ||
        s.batch.size() != s.per_node.size() || s.batch.size() != s.cpus10.size() || s.batch.empty()) {
        throw std::runtime_error("scenario " + tokens[1] + ": per-stage lists differ in length");
    }
    return s;
}

// The scenario line as gen_fixture.py writes it (the same field order and formats).
std::string format_scenario(const Scenario& s) {
    return "scenario " + std::to_string(s.index) + " stages=" + std::to_string(s.batch.size()) +
           " nodecpus=" + std::to_string(s.node_cpus) + " input=" + std::to_string(s.input) +
           " batch=" + join_ints(s.batch, ",") + " slots=" + join_ints(s.slots, ",") +
           " workers=" + format_optional_list(s.workers) + " pernode10=" + format_optional_list(s.per_node) +
           " cpus10=" + join_ints(s.cpus10, ",") + " return_last=" + std::to_string(s.return_last) +
           " latency=" + std::to_string(s.latency) + " dt_ms=" + std::to_string(s.dt_ms) +
           " steal=" + std::to_string(s.steal) + " poll=" + std::to_string(s.poll) +
           " lifetime_m=" + std::to_string(s.lifetime_m) + " restart_m=" + std::to_string(s.restart_m);
}

// ---------------------------------------------------------------------------
// The simulated world: the clock and the fake Ray side. It follows the generator's Store.
// ---------------------------------------------------------------------------

class SimWorld : public rt::ActorRuntime {
public:
    struct Call {
        rt::ObjectHandle dyn = 0;
        rt::ObjectHandle meta = 0;
        std::vector<rt::ObjectHandle> outs;
        std::vector<rt::ObjectHandle> key;
        long long latency = 1;
        bool started = false;
        long long start_round = 0;
        double start_time = 0.0;
    };

    struct Actor {
        std::string worker_id;
        long long extra_latency = 0;
        std::deque<rt::ObjectHandle> queue;  // dynamic references of calls not started yet, FIFO
        rt::ObjectHandle current = 0;        // dynamic reference of the running call, 0 for none
    };

    void reset(long long latency, long long dt_ms) {
        next_ref_ = 1;
        next_handle_ = 0;
        round = 0;
        now = 0.0;
        base_latency_ = latency;
        dt = static_cast<double>(dt_ms) / 1000.0;
        actors_.clear();
        calls_.clear();
        setups_.clear();
    }

    // The fake object store: references are numbered in creation order (ray.put, the setup calls, a process_data
    // call's dynamic reference, its metadata reference and one reference per output).
    rt::ObjectHandle new_ref() { return next_ref_++; }

    // ActorRuntime
    rt::ActorHandle create_actor(const std::string& worker_id, const std::string& node) override {
        (void)node;
        const rt::ActorHandle handle = ++next_handle_;
        Actor actor;
        actor.worker_id = worker_id;
        actor.extra_latency = (handle * 5) % 9;  // gen_fixture.py: a handle-dependent speed
        actors_.push_back(actor);
        return handle;
    }

    rt::ObjectHandle setup_on_node(rt::ActorHandle actor) override {
        (void)actor;
        const rt::ObjectHandle ref = new_ref();
        setups_[ref] = round;
        return ref;
    }

    rt::ObjectHandle setup(rt::ActorHandle actor) override {
        (void)actor;
        const rt::ObjectHandle ref = new_ref();
        setups_[ref] = round;
        return ref;
    }

    void get_setup(rt::ObjectHandle setup_ref) override {
        (void)setup_ref;  // the generator's setup calls never fail
    }

    rt::ObjectHandle process_data(const std::string& worker_id,
                                  const std::vector<rt::ObjectHandle>& data_refs) override {
        Actor& actor = find_actor(worker_id);
        Call call;
        call.dyn = new_ref();
        call.meta = new_ref();
        for (std::size_t i = 0; i < data_refs.size(); ++i) {
            call.outs.push_back(new_ref());
        }
        call.key = data_refs;
        call.latency = base_latency_ + actor.extra_latency;
        calls_[call.dyn] = call;
        actor.queue.push_back(call.dyn);
        return call.dyn;
    }

    bool cancel_task(const std::string& worker_id, const std::vector<rt::ObjectHandle>& data_refs) override {
        Actor& actor = find_actor(worker_id);
        for (std::size_t i = 0; i < actor.queue.size(); ++i) {
            const rt::ObjectHandle dyn = actor.queue[i];
            if (calls_.at(dyn).key == data_refs) {
                actor.queue.erase(actor.queue.begin() + static_cast<std::ptrdiff_t>(i));
                calls_.erase(dyn);
                return true;
            }
        }
        return false;
    }

    std::vector<rt::ObjectHandle> wait_ready(const std::vector<rt::ObjectHandle>& object_refs) override {
        std::vector<rt::ObjectHandle> ready;
        for (rt::ObjectHandle ref : object_refs) {
            if (is_ready(ref)) {
                ready.push_back(ref);
            }
        }
        return ready;
    }

    void cancel_object(const std::vector<rt::ObjectHandle>& object_refs) override { (void)object_refs; }

    rt::TaskResult get_result(rt::ObjectHandle dynamic_ref) override {
        const std::map<rt::ObjectHandle, Call>::const_iterator it = calls_.find(dynamic_ref);
        if (it == calls_.end() || !it->second.started) {
            throw std::logic_error("get_result on a reference that is not finished");
        }
        const Call& call = it->second;
        rt::TaskResult result;
        result.metadata.timing.process_start_time_s = call.start_time;
        result.metadata.timing.process_end_time_s = now;
        result.metadata.failure_info.should_process_further = true;
        result.metadata.failure_info.should_restart_worker = false;
        result.metadata.failure_info.failures_return_nones = false;
        result.metadata.serialized_input_size = 0;
        result.metadata.num_returns = call.outs.size();
        result.out_data = call.outs;
        return result;
    }

    void kill(const std::string& worker_id) override {
        for (std::size_t i = 0; i < actors_.size(); ++i) {
            if (actors_[i].worker_id != worker_id) {
                continue;
            }
            const Actor& actor = actors_[i];
            for (rt::ObjectHandle dyn : actor.queue) {
                calls_.erase(dyn);
            }
            if (actor.current != 0) {
                calls_.erase(actor.current);
            }
            actors_.erase(actors_.begin() + static_cast<std::ptrdiff_t>(i));
            return;
        }
    }

    // Round boundary, after the round counter moved: calls that are due finish, and each idle actor starts the first
    // call of its queue.
    void progress() {
        for (Actor& actor : actors_) {
            if (actor.current != 0) {
                const Call& running = calls_.at(actor.current);
                if (round >= running.start_round + running.latency) {
                    actor.current = 0;
                }
            }
            if (actor.current == 0 && !actor.queue.empty()) {
                const rt::ObjectHandle dyn = actor.queue.front();
                actor.queue.pop_front();
                Call& call = calls_.at(dyn);
                call.started = true;
                call.start_round = round;
                call.start_time = now;
                actor.current = dyn;
            }
        }
    }

    long long round = 0;
    double now = 0.0;
    double dt = 0.0;

private:
    bool is_ready(rt::ObjectHandle ref) const {
        const std::map<rt::ObjectHandle, Call>::const_iterator call = calls_.find(ref);
        if (call != calls_.end()) {
            return call->second.started && round >= call->second.start_round + call->second.latency;
        }
        const std::map<rt::ObjectHandle, long long>::const_iterator setup = setups_.find(ref);
        if (setup != setups_.end()) {
            return round > setup->second;
        }
        return false;
    }

    Actor& find_actor(const std::string& worker_id) {
        for (Actor& actor : actors_) {
            if (actor.worker_id == worker_id) {
                return actor;
            }
        }
        throw std::logic_error("no actor named " + worker_id);
    }

    rt::ObjectHandle next_ref_ = 1;
    rt::ActorHandle next_handle_ = 0;
    long long base_latency_ = 1;
    std::vector<Actor> actors_;
    std::map<rt::ObjectHandle, Call> calls_;
    std::map<rt::ObjectHandle, long long> setups_;
};

// ---------------------------------------------------------------------------
// The round line (gen_fixture.py format_round)
// ---------------------------------------------------------------------------

long long fmt_ms(double seconds) {
    return static_cast<long long>(std::floor(seconds * 1000.0 + 0.5));
}

std::string format_round(const bt::RoundView& view, const SimWorld& world) {
    std::vector<std::string> pool_fields;
    for (const rt::ActorPool* pool : view.pools) {
        const std::vector<long long> values = {
            static_cast<long long>(pool->slots_per_actor()),
            static_cast<long long>(pool->num_ready_actors()),
            static_cast<long long>(pool->num_pending_actors()),
            static_cast<long long>(pool->num_used_slots()),
            static_cast<long long>(pool->task_queue().size()),
            static_cast<long long>(pool->completed_tasks().size()),
            pool->num_completed_tasks(),
            static_cast<long long>(pool->worker_groups().size()),
            static_cast<long long>(view.allocator.get_workers_in_stage(pool->name()).size()),
        };
        pool_fields.push_back(join_ints(values, ":"));
    }
    std::string pools;
    for (std::size_t i = 0; i < pool_fields.size(); ++i) {
        if (i != 0) {
            pools += ";";
        }
        pools += pool_fields[i];
    }
    return "r=" + std::to_string(view.round) + " t=" + std::to_string(fmt_ms(world.now)) +
           " stage=" + std::to_string(view.stage) + " latest=" + fmt_groups(view.completed) +
           " out=" + std::to_string(view.outputs.size()) + " pools=" + pools;
}

// ---------------------------------------------------------------------------
// Replay
// ---------------------------------------------------------------------------

std::vector<std::string> read_lines(const std::string& path) {
    std::ifstream in(path, std::ios::binary);
    if (!in) {
        throw std::runtime_error("cannot open " + path);
    }
    std::vector<std::string> lines;
    std::string line;
    while (std::getline(in, line)) {
        if (!line.empty() && line.back() == '\r') {
            line.pop_back();
        }
        lines.push_back(line);
    }
    return lines;
}

// Builds the C++ objects of one scenario and runs run_pipeline with the simulated world. Each line the hooks produce
// is compared with the fixture as it is produced. Returns the number of lines compared.
std::size_t replay_scenario(const Scenario& scenario, const std::vector<std::string>& lines, std::size_t& pos,
                            SimWorld& world) {
    std::map<std::string, sc::NodeResources> node_map;
    node_map.emplace("n0", sc::NodeResources(sc::FixedUtil::from_num(0.0),
                                             sc::FixedUtil::from_num(static_cast<double>(scenario.node_cpus)),
                                             std::vector<sc::GpuResources>(), "n0"));
    const sc::ClusterResources cluster(std::move(node_map));

    bt::BatchPipelineSpec spec;
    spec.pipeline.config.execution_mode = sp::ExecutionMode::kBatch;
    spec.pipeline.config.enable_work_stealing = scenario.steal != 0;
    spec.pipeline.config.max_tasks_to_poll_per_chunk = scenario.poll;
    spec.pipeline.config.return_last_stage_outputs = scenario.return_last != 0;
    for (std::size_t idx = 0; idx < scenario.batch.size(); ++idx) {
        sp::StageSpec stage_spec;
        stage_spec.stage_class_name = "Cls" + std::to_string(idx);
        if (scenario.workers[idx] >= 0) {
            stage_spec.has_num_workers = true;
            stage_spec.num_workers = scenario.workers[idx];
        } else {
            stage_spec.has_num_workers_per_node = true;
            stage_spec.num_workers_per_node = static_cast<double>(scenario.per_node[idx]) / 10.0;
        }
        stage_spec.has_slots_per_actor = true;
        stage_spec.slots_per_actor = scenario.slots[idx];
        stage_spec.has_worker_max_lifetime_m = true;
        stage_spec.worker_max_lifetime_m = scenario.lifetime_m;
        stage_spec.has_worker_restart_interval_m = true;
        stage_spec.worker_restart_interval_m = scenario.restart_m;
        stage_spec.has_num_setup_attempts_python = true;
        stage_spec.num_setup_attempts_python = 1;
        stage_spec.has_num_run_attempts_python = true;
        stage_spec.num_run_attempts_python = 1;
        stage_spec.has_ignore_failures = true;
        stage_spec.ignore_failures = false;
        stage_spec.has_reset_workers_on_failure = true;
        stage_spec.reset_workers_on_failure = false;
        st::PipelineStageSpec stage;
        stage.spec = stage_spec;
        stage.stage_batch_size = static_cast<std::size_t>(scenario.batch[idx]);
        stage.required_resources.cpus = static_cast<float>(static_cast<double>(scenario.cpus10[idx]) / 10.0);
        stage.required_resources.gpus = 0.0f;
        stage.required_resources.is_spmd = false;
        spec.pipeline.stages.push_back(stage);
    }
    for (long long value = 1; value <= scenario.input; ++value) {
        spec.input_data.push_back(value);
    }

    world.reset(scenario.latency, scenario.dt_ms);
    sc::WorkerAllocator allocator(cluster);

    std::size_t compared = 0;
    std::size_t mismatches = 0;
    std::string first_mismatch;

    auto expect_line = [&](const std::string& produced, const std::string& where) {
        if (pos >= lines.size()) {
            throw std::runtime_error("fixture ends before " + where);
        }
        if (produced != lines[pos]) {
            ++mismatches;
            if (mismatches <= kMaxReportedMismatches) {
                std::cerr << "mismatch at fixture line " << (pos + 1) << " (scenario " << scenario.index << ", "
                          << where << ")\n  fixture:  " << lines[pos] << "\n  computed: " << produced << "\n";
            }
            if (first_mismatch.empty()) {
                first_mismatch = "fixture line " + std::to_string(pos + 1);
            }
        }
        ++pos;
        ++compared;
    };

    bt::BatchHooks hooks;
    hooks.clock = [&world]() { return world.now; };
    hooks.sleep = [&world](double seconds) { world.now += seconds; };
    hooks.put = [&world](rt::ObjectHandle value) {
        (void)value;
        return world.new_ref();
    };
    hooks.on_stage_start = [&](std::size_t stage, const std::vector<st::Task>& inputs) {
        expect_line("stage " + std::to_string(stage) + " start groups=" + fmt_groups(inputs), "stage start");
    };
    hooks.on_round_end = [&](const bt::RoundView& view) {
        if (view.round != world.round) {
            throw std::logic_error("round counter out of step with the loop");
        }
        if (world.round >= kMaxRounds) {
            throw std::runtime_error("the loop did not finish within the round limit");
        }
        expect_line(format_round(view, world), "round line");
        world.now += world.dt;
        world.round += 1;
        world.progress();
    };
    hooks.on_stage_end = [&](std::size_t stage, const std::vector<rt::ObjectHandle>& outputs) {
        expect_line("stage " + std::to_string(stage) + " end out=" + fmt_ids(outputs), "stage end");
    };

    const st::PipelineResult result = bt::run_pipeline(spec, cluster, allocator, world, hooks);

    std::string outputs;
    if (!result.has_outputs) {
        outputs = "returned=0 outputs=-";
    } else {
        outputs = "returned=1 outputs=" + fmt_ids(result.outputs);
    }
    expect_line("end hooks=" + std::to_string(world.round) + " " + outputs, "end line");

    if (mismatches != 0) {
        throw std::runtime_error(std::to_string(mismatches) + " lines differ, first at " + first_mismatch);
    }
    return compared;
}

std::size_t replay_fixture(const std::string& path) {
    const std::vector<std::string> lines = read_lines(path);
    std::size_t pos = 0;
    std::size_t scenarios = 0;
    std::size_t compared = 0;
    SimWorld world;
    while (pos < lines.size()) {
        const std::string& header = lines[pos];
        const Scenario scenario = parse_scenario(header);
        check(format_scenario(scenario) == header,
              "scenario " + std::to_string(scenario.index) + " rebuilds to its line");
        ++pos;
        compared += 1 + replay_scenario(scenario, lines, pos, world);  // the scenario line and its lines
        ++scenarios;
    }
    if (scenarios < kMinScenarios) {
        throw std::runtime_error("the fixture has " + std::to_string(scenarios) + " scenarios; at least " +
                                 std::to_string(kMinScenarios) + " are required");
    }
    std::cout << "cosmos_xenna batch: " << scenarios << " scenarios, " << compared
              << " fixture lines replayed, all identical\n";
    return compared;
}

// ---------------------------------------------------------------------------
// Deterministic checks
// ---------------------------------------------------------------------------

// Runs f and returns the class of the exception it throws, or "none".
template <typename F>
std::string thrown_by(F f) {
    try {
        f();
    } catch (const std::invalid_argument&) {
        return "invalid_argument";
    } catch (const std::out_of_range&) {
        return "out_of_range";
    } catch (const std::logic_error&) {
        return "logic_error";
    } catch (const std::exception&) {
        return "other";
    }
    return "none";
}

sc::ClusterResources one_node_cluster(double cpus) {
    std::map<std::string, sc::NodeResources> node_map;
    node_map.emplace("n0", sc::NodeResources(sc::FixedUtil::from_num(0.0), sc::FixedUtil::from_num(cpus),
                                             std::vector<sc::GpuResources>(), "n0"));
    return sc::ClusterResources(std::move(node_map));
}

// A one-stage batch pipeline: num_workers workers of cpus each, batch size 1, slots 2, no stealing.
bt::BatchPipelineSpec small_spec(long long num_workers, bool return_last) {
    bt::BatchPipelineSpec spec;
    spec.pipeline.config.execution_mode = sp::ExecutionMode::kBatch;
    spec.pipeline.config.return_last_stage_outputs = return_last;
    sp::StageSpec stage_spec;
    stage_spec.stage_class_name = "Cls0";
    stage_spec.has_num_workers = true;
    stage_spec.num_workers = num_workers;
    stage_spec.has_slots_per_actor = true;
    stage_spec.slots_per_actor = 2;
    stage_spec.has_worker_max_lifetime_m = true;
    stage_spec.worker_max_lifetime_m = 0;
    stage_spec.has_worker_restart_interval_m = true;
    stage_spec.worker_restart_interval_m = 1;
    stage_spec.has_num_setup_attempts_python = true;
    stage_spec.num_setup_attempts_python = 1;
    stage_spec.has_num_run_attempts_python = true;
    stage_spec.num_run_attempts_python = 1;
    stage_spec.has_ignore_failures = true;
    stage_spec.ignore_failures = false;
    stage_spec.has_reset_workers_on_failure = true;
    stage_spec.reset_workers_on_failure = false;
    st::PipelineStageSpec stage;
    stage.spec = stage_spec;
    stage.stage_batch_size = 1;
    stage.required_resources = sc::Resources(1.0f, 0.0f, false);
    spec.pipeline.stages.push_back(stage);
    for (rt::ObjectHandle value = 1; value <= 3; ++value) {
        spec.input_data.push_back(value);
    }
    return spec;
}

void check_result_contract() {
    // return_last_stage_outputs decides only whether the last stage's outputs are returned. Three inputs through one
    // worker: with the flag set, all three come back; without it, the result is None (has_outputs false).
    SimWorld world;
    world.reset(1, 1000);
    const sc::ClusterResources cluster = one_node_cluster(8.0);
    bt::BatchHooks hooks;
    hooks.clock = [&world]() { return world.now; };
    hooks.sleep = [&world](double seconds) { world.now += seconds; };
    hooks.on_round_end = [&world](const bt::RoundView&) {
        world.round += 1;
        world.progress();
    };

    {
        sc::WorkerAllocator allocator(cluster);
        const st::PipelineResult result = bt::run_pipeline(small_spec(1, true), cluster, allocator, world, hooks);
        check(result.has_outputs, "return_last_stage_outputs returns the outputs");
        check(result.outputs.size() == 3, "three inputs give three outputs");
    }
    world.reset(1, 1000);
    {
        sc::WorkerAllocator allocator(cluster);
        const st::PipelineResult result = bt::run_pipeline(small_spec(1, false), cluster, allocator, world, hooks);
        check(!result.has_outputs, "without return_last_stage_outputs there is no result (upstream None)");
        check(result.outputs.empty(), "no outputs without return_last_stage_outputs");
    }
}

void check_error_paths() {
    SimWorld world;
    world.reset(1, 1000);
    const sc::ClusterResources cluster = one_node_cluster(8.0);
    const bt::BatchHooks hooks;

    {
        sc::WorkerAllocator allocator(cluster);
        bt::BatchPipelineSpec no_stages;
        no_stages.pipeline.config.execution_mode = sp::ExecutionMode::kBatch;
        check(thrown_by([&]() { bt::run_pipeline(no_stages, cluster, allocator, world, hooks); }) == "out_of_range",
              "an empty pipeline is the IndexError of stages[0] (line 99)");
    }
    {
        sc::WorkerAllocator allocator(cluster);
        bt::BatchPipelineSpec no_slots = small_spec(1, true);
        no_slots.pipeline.stages[0].spec.has_slots_per_actor = false;
        check(thrown_by([&]() { bt::run_pipeline(no_slots, cluster, allocator, world, hooks); }) == "logic_error",
              "slots_per_actor None is an assert (logic_error)");
    }
    {
        sc::WorkerAllocator allocator(cluster);
        bt::BatchPipelineSpec negative = small_spec(1, true);
        negative.pipeline.stages[0].spec.has_num_workers = false;
        negative.pipeline.stages[0].spec.has_num_workers_per_node = true;
        negative.pipeline.stages[0].spec.num_workers_per_node = -1.0;
        check(thrown_by([&]() { bt::run_pipeline(negative, cluster, allocator, world, hooks); }) == "invalid_argument",
              "a negative worker count cannot be a Rust usize (invalid_argument)");
    }
}

void run_unit_checks() {
    check_result_contract();
    check_error_paths();
}

}  // namespace

int main(int argc, char** argv) {
    if (argc != 2) {
        std::cerr << "usage: " << argv[0] << " <cosmos_batch_fixture.txt>\n";
        return 2;
    }
    try {
        replay_fixture(argv[1]);
    } catch (const std::exception& error) {
        std::cerr << "fixture replay failed: " << error.what() << "\n";
        return 1;
    }
    run_unit_checks();
    if (g_failures != 0) {
        std::cerr << g_failures << " checks failed\n";
        return 1;
    }
    std::cout << "cosmos_xenna batch: checks passed\n";
    return 0;
}
