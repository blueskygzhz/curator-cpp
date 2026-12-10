// Tests for the SERVING mode of the C++ port of upstream cosmos-xenna 0.2.0 streaming.run_pipeline (streaming.py lines
// 697-709, 723-727 and 799-801; see streaming_loop.h).
//
//  1. A round-by-round replay of tests/fixtures/cosmos_serving_fixture.txt, generated from the upstream run_pipeline in
//     SERVING mode by tools/fixtures/cosmos_serving/gen_fixture.py. The fixture has one "scenario" line per run, then one
//     "r=" line per round and an "end" line (or an "error=assert" line). The replay parses the scenario line, rebuilds it
//     from the parsed values and requires the same text. It then runs run_pipeline with a scripted source and sink, and
//     at every round end (where upstream calls rate_limiter.sleep()) it formats the round's state, requires it to equal
//     the next fixture line byte for byte, and advances the simulated world and the arrivals the same way the generator
//     does. The end line is compared after run_pipeline returns.
//  2. Deterministic checks for the rules of the serving queues: a partial ServingQueues and a SERVING run without queues
//     are argument errors.
//
// Usage: curator-cosmos-xenna-serving-tests <path to cosmos_serving_fixture.txt>

#include "curator/third_party/cosmos_xenna/pipelines/private/streaming_loop.h"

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
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace {

namespace sc = curator::cosmos_xenna::scheduling;
namespace sp = curator::cosmos_xenna::pipelines::private_;
namespace st = curator::cosmos_xenna::pipelines::streaming;
namespace rt = curator::cosmos_xenna::ray_utils;

// The fixture has 40 scenarios. The task asks for at least 30; fewer would mean a truncated file.
constexpr std::size_t kMinScenarios = 30;
constexpr std::size_t kMaxReportedMismatches = 5;
constexpr long long kMaxRounds = 6000;
// The scripted source's stop item (upstream's None task). Item values are positive.
constexpr long long kStopItem = -1;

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

std::string join_bools(const std::vector<bool>& flags) {
    std::string out;
    for (std::size_t i = 0; i < flags.size(); ++i) {
        if (i != 0) {
            out += ",";
        }
        out += flags[i] ? "1" : "0";
    }
    return out;
}

// ---------------------------------------------------------------------------
// Scenario line: "scenario <index> key=value ..." (see gen_fixture.py)
// ---------------------------------------------------------------------------

using Arrival = std::pair<long long, long long>;  // (round at whose end the items are queued, number of items)

struct Scenario {
    long long index = 0;
    std::vector<long long> node_cpus;
    long long input = 0;
    std::vector<long long> batch;
    std::vector<long long> slots;
    std::vector<long long> fixed;  // -1 for '-' (the autoscaler's choice); the generator always fixes it
    std::vector<long long> cpus10;
    long long window_ms = 0;
    long long min_points = 0;
    long long interval_ms = 0;
    long long mult_pct = 0;
    long long lower = 0;
    long long steal = 0;
    long long poll = 0;
    long long lifetime_m = 0;
    long long restart_m = 0;
    long long return_last = 0;
    long long latency = 0;
    long long dt_ms = 0;
    long long exec_delay = 0;
    long long seed = 0;
    bool serving = false;  // mode=serving (execution_mode SERVING), else mode=streaming
    long long sink = 0;    // sink=1: serving_queues are given
    std::vector<Arrival> arrive;
    bool has_stop = false;
    long long stop = 0;
};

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

std::string format_fixed_list(const std::vector<long long>& values) {
    std::string out;
    for (std::size_t i = 0; i < values.size(); ++i) {
        if (i != 0) {
            out += ",";
        }
        out += values[i] < 0 ? "-" : std::to_string(values[i]);
    }
    return out;
}

std::vector<Arrival> parse_arrivals(const std::string& text) {
    std::vector<Arrival> out;
    if (text == "-") {
        return out;
    }
    for (const std::string& item : split(text, ',')) {
        const std::vector<std::string> parts = split(item, ':');
        if (parts.size() != 2) {
            throw std::runtime_error("bad arrival: " + item);
        }
        out.emplace_back(parse_int(parts[0]), parse_int(parts[1]));
    }
    return out;
}

std::string format_arrivals(const std::vector<Arrival>& arrivals) {
    if (arrivals.empty()) {
        return "-";
    }
    std::string out;
    for (std::size_t i = 0; i < arrivals.size(); ++i) {
        if (i != 0) {
            out += ",";
        }
        out += std::to_string(arrivals[i].first) + ":" + std::to_string(arrivals[i].second);
    }
    return out;
}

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
    Scenario out;
    out.index = parse_int(tokens[1]);
    out.node_cpus = parse_list(field("nodes"));
    out.input = parse_int(field("input"));
    out.batch = parse_list(field("batch"));
    out.slots = parse_list(field("slots"));
    out.fixed = parse_list(field("fixed"));
    out.cpus10 = parse_list(field("cpus10"));
    out.window_ms = parse_int(field("window_ms"));
    out.min_points = parse_int(field("min_points"));
    out.interval_ms = parse_int(field("interval_ms"));
    out.mult_pct = parse_int(field("mult_pct"));
    out.lower = parse_int(field("lower"));
    out.steal = parse_int(field("steal"));
    out.poll = parse_int(field("poll"));
    out.lifetime_m = parse_int(field("lifetime_m"));
    out.restart_m = parse_int(field("restart_m"));
    out.return_last = parse_int(field("return_last"));
    out.latency = parse_int(field("latency"));
    out.dt_ms = parse_int(field("dt_ms"));
    out.exec_delay = parse_int(field("exec_delay"));
    out.seed = parse_int(field("seed"));
    if (field("mode") != "serving" && field("mode") != "streaming") {
        throw std::runtime_error("bad mode: " + field("mode"));
    }
    out.serving = field("mode") == "serving";
    out.sink = parse_int(field("sink"));
    out.arrive = parse_arrivals(field("arrive"));
    out.has_stop = field("stop") != "-";
    out.stop = out.has_stop ? parse_int(field("stop")) : 0;
    return out;
}

// The scenario line as gen_fixture.py writes it (the same field order and formats).
std::string format_scenario(const Scenario& s) {
    return "scenario " + std::to_string(s.index) + " stages=" + std::to_string(s.batch.size()) +
           " nodes=" + join_ints(s.node_cpus, ",") + " input=" + std::to_string(s.input) +
           " batch=" + join_ints(s.batch, ",") + " slots=" + join_ints(s.slots, ",") +
           " fixed=" + format_fixed_list(s.fixed) + " cpus10=" + join_ints(s.cpus10, ",") +
           " window_ms=" + std::to_string(s.window_ms) + " min_points=" + std::to_string(s.min_points) +
           " interval_ms=" + std::to_string(s.interval_ms) + " mult_pct=" + std::to_string(s.mult_pct) +
           " lower=" + std::to_string(s.lower) + " steal=" + std::to_string(s.steal) +
           " poll=" + std::to_string(s.poll) + " lifetime_m=" + std::to_string(s.lifetime_m) +
           " restart_m=" + std::to_string(s.restart_m) + " return_last=" + std::to_string(s.return_last) +
           " latency=" + std::to_string(s.latency) + " dt_ms=" + std::to_string(s.dt_ms) +
           " exec_delay=" + std::to_string(s.exec_delay) + " seed=" + std::to_string(s.seed) +
           " mode=" + (s.serving ? "serving" : "streaming") + " sink=" + std::to_string(s.sink) +
           " arrive=" + format_arrivals(s.arrive) + " stop=" + (s.has_stop ? std::to_string(s.stop) : "-");
}

// ---------------------------------------------------------------------------
// The simulated world: the clock, the fake Ray side and the deferred executor. It follows the generator's Store.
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

    struct Job {
        Job(long long due_round, std::function<void()> job) : due(due_round), run(std::move(job)), ran(false) {}

        long long due;
        std::function<void()> run;
        bool ran;
    };

    void reset(long long latency, long long dt_ms, long long exec_delay) {
        next_ref_ = 1;
        next_handle_ = 0;
        round = 0;
        now = 0.0;
        base_latency_ = latency;
        dt = static_cast<double>(dt_ms) / 1000.0;
        exec_delay_ = exec_delay;
        actors_.clear();
        calls_.clear();
        setups_.clear();
        jobs_.clear();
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

    rt::ObjectHandle process_data(const std::string& worker_id, const std::vector<rt::ObjectHandle>& data_refs) override {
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

    // Round boundary, after the round counter moved: calls that are due finish, and each idle actor starts the
    // first call of its queue.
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

    // Deferred executor: the jobs due at this round run, in submission order.
    void submit(std::function<void()> job) { jobs_.push_back(Job(round + exec_delay_, std::move(job))); }

    void pump() {
        for (Job& job : jobs_) {
            if (!job.ran && job.due <= round) {
                job.ran = true;
                job.run();
            }
        }
        jobs_.erase(std::remove_if(jobs_.begin(), jobs_.end(), [](const Job& job) { return job.ran; }), jobs_.end());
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
    long long exec_delay_ = 0;
    std::vector<Actor> actors_;
    std::map<rt::ObjectHandle, Call> calls_;
    std::map<rt::ObjectHandle, long long> setups_;
    std::vector<Job> jobs_;
};

// ---------------------------------------------------------------------------
// The scripted ServingQueues: the source delivers the arrivals of the scenario (the stop item ends the loop), and the
// sink records each reference it is given. The generator's Serving class is the model.
// ---------------------------------------------------------------------------

class ScriptedServing : public st::ServingSource, public st::ServingSink {
public:
    st::ServingGet try_get(rt::ObjectHandle* item) override {
        if (queue_.empty()) {
            return st::ServingGet::kEmpty;
        }
        const long long value = queue_.front();
        queue_.pop_front();
        if (value == kStopItem) {
            stopped_ = true;
            return st::ServingGet::kStop;
        }
        *item = value;
        has_got_ = true;
        got_ = value;
        return st::ServingGet::kItem;
    }

    void put(rt::ObjectHandle data_ref) override {
        round_sinks_.push_back(data_ref);
        ++sunk_;
    }

    // Arrivals and the stop item of one round (round -1 before the loop), as the generator's push_round.
    void push_round(const Scenario& scenario, long long round, long long* next_value) {
        for (const Arrival& arrival : scenario.arrive) {
            if (arrival.first == round) {
                for (long long k = 0; k < arrival.second; ++k) {
                    queue_.push_back(*next_value);
                    ++*next_value;
                }
            }
        }
        if (scenario.has_stop && scenario.stop == round) {
            queue_.push_back(kStopItem);
        }
    }

    void reset() {
        queue_.clear();
        has_got_ = false;
        got_ = 0;
        round_sinks_.clear();
        sunk_ = 0;
        stopped_ = false;
    }

    // The round's polled item and sink ids, cleared for the next round (the round line reads them once).
    bool take_got(long long* got) {
        const bool had = has_got_;
        *got = got_;
        has_got_ = false;
        return had;
    }
    std::vector<rt::ObjectHandle> take_sinks() {
        std::vector<rt::ObjectHandle> out;
        out.swap(round_sinks_);
        return out;
    }
    long long sunk() const { return sunk_; }
    bool stopped() const { return stopped_; }

private:
    std::deque<long long> queue_;
    bool has_got_ = false;
    long long got_ = 0;
    std::vector<rt::ObjectHandle> round_sinks_;
    long long sunk_ = 0;
    bool stopped_ = false;
};

// ---------------------------------------------------------------------------
// The round line (gen_fixture.py format_round)
// ---------------------------------------------------------------------------

long long fmt_ms(double seconds) {
    return static_cast<long long>(std::floor(seconds * 1000.0 + 0.5));
}

std::string format_round(const st::RoundView& view, const SimWorld& world, ScriptedServing& serving) {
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
    std::vector<long long> queue_sizes;
    for (const st::Queue& queue : view.queues) {
        queue_sizes.push_back(queue.size());
    }
    const long long out = view.queues.empty() ? 0 : view.queues.back().size();
    long long got = 0;
    const std::string got_text = serving.take_got(&got) ? std::to_string(got) : std::string("-");
    const std::vector<rt::ObjectHandle> sinks = serving.take_sinks();
    const std::vector<long long> sink_ids(sinks.begin(), sinks.end());
    const std::string sink_text = sink_ids.empty() ? std::string("-") : join_ints(sink_ids, ",");
    return "r=" + std::to_string(view.round) + " t=" + std::to_string(fmt_ms(world.now)) +
           " ap=" + (view.autoscale_pending ? "1" : "0") + " done=" + join_bools(view.stage_is_dones) +
           " in=" + std::to_string(view.input_queue.size()) + " q=" + join_ints(queue_sizes, ",") +
           " out=" + std::to_string(out) + " pools=" + pools + " got=" + got_text + " sink=" + sink_text;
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

// Builds the C++ objects of one scenario and runs run_pipeline with the simulated world. Each round's line and the
// end line are compared with the fixture as they are produced. Returns the number of lines compared.
std::size_t replay_scenario(const Scenario& scenario, const std::vector<std::string>& lines, std::size_t& pos,
                            SimWorld& world) {
    std::map<std::string, sc::NodeResources> node_map;
    for (std::size_t n = 0; n < scenario.node_cpus.size(); ++n) {
        const std::string name = "n" + std::to_string(n);
        node_map.emplace(name, sc::NodeResources(sc::FixedUtil::from_num(0.0),
                                                 sc::FixedUtil::from_num(static_cast<double>(scenario.node_cpus[n])),
                                                 std::vector<sc::GpuResources>(), name));
    }
    const sc::ClusterResources cluster(std::move(node_map));

    st::LoopPipelineSpec spec;
    spec.pipeline.config.execution_mode = scenario.serving ? sp::ExecutionMode::kServing : sp::ExecutionMode::kStreaming;
    spec.pipeline.config.enable_work_stealing = scenario.steal != 0;
    spec.pipeline.config.max_tasks_to_poll_per_chunk = scenario.poll;
    spec.pipeline.config.return_last_stage_outputs = scenario.return_last != 0;
    spec.pipeline.config.has_mode_specific = true;
    spec.pipeline.config.mode_specific.autoscale_interval_s = static_cast<double>(scenario.interval_ms) / 1000.0;
    spec.pipeline.config.mode_specific.autoscale_speed_estimation_window_duration_s =
        static_cast<double>(scenario.window_ms) / 1000.0;
    spec.pipeline.config.mode_specific.autoscale_speed_estimation_min_data_points = scenario.min_points;
    spec.pipeline.config.mode_specific.max_queued_multiplier = static_cast<double>(scenario.mult_pct) / 100.0;
    spec.pipeline.config.mode_specific.max_queued_lower_bound = scenario.lower;
    for (std::size_t idx = 0; idx < scenario.batch.size(); ++idx) {
        sp::StageSpec stage_spec;
        stage_spec.stage_class_name = "Cls" + std::to_string(idx);
        stage_spec.has_num_workers = scenario.fixed[idx] >= 0;
        stage_spec.num_workers = scenario.fixed[idx] >= 0 ? scenario.fixed[idx] : 0;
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
    // The input is the values 1..input (the initial input, put by the loop at stage 0); arrivals number on from there.
    for (long long value = 1; value <= scenario.input; ++value) {
        spec.input_data.push_back(value);
    }
    long long next_value = scenario.input + 1;

    world.reset(scenario.latency, scenario.dt_ms, scenario.exec_delay);
    sc::WorkerAllocator allocator(cluster);
    st::PyRandom rng(scenario.seed);

    ScriptedServing serving;
    serving.reset();
    serving.push_round(scenario, -1, &next_value);  // the arrivals before the loop (round -1)
    st::ServingQueues queues;
    queues.source = &serving;
    queues.sink = &serving;
    // serving_queues is given when the fixture has a sink. In SERVING mode without it, run_pipeline must refuse.
    spec.serving_queues = scenario.sink != 0 ? &queues : nullptr;

    std::size_t compared = 0;
    std::size_t mismatches = 0;
    std::string first_mismatch;

    auto expect_line = [&](const std::string& produced, const char* where) {
        if (pos >= lines.size()) {
            throw std::runtime_error(std::string("fixture ends before ") + where);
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

    st::LoopHooks hooks;
    hooks.clock = [&world]() { return world.now; };
    hooks.sleep = [&world](double seconds) { world.now += seconds; };
    hooks.executor = [&world](std::function<void()> job) { world.submit(std::move(job)); };
    hooks.put = [&world](rt::ObjectHandle value) {
        (void)value;
        return world.new_ref();
    };
    hooks.on_round_end = [&](const st::RoundView& view) {
        if (view.round != world.round) {
            throw std::logic_error("round counter out of step with the loop");
        }
        if (world.round >= kMaxRounds) {
            throw std::runtime_error("the loop did not finish within the round limit");
        }
        expect_line(format_round(view, world, serving), "round line");
        world.pump();
        world.now += world.dt;
        serving.push_round(scenario, world.round, &next_value);  // polled in the next round
        world.round += 1;
        world.progress();
    };

    bool asserted = false;
    st::PipelineResult result;
    try {
        result = st::run_pipeline(spec, cluster, allocator, world, rng, hooks);
    } catch (const std::invalid_argument&) {
        // upstream AssertionError (streaming.py line 699): SERVING without serving_queues, and only that case.
        if (!(scenario.serving && scenario.sink == 0)) {
            throw;
        }
        asserted = true;
    }

    if (asserted) {
        expect_line("end hooks=" + std::to_string(world.round) + " error=assert", "end line");
    } else {
        if (scenario.serving && !serving.stopped()) {
            throw std::runtime_error("scenario " + std::to_string(scenario.index) +
                                     ": the serving loop ended without the stop item");
        }
        std::string outputs;
        if (!result.has_outputs) {
            outputs = "returned=0 outputs=-";
        } else {
            std::vector<long long> ids(result.outputs.begin(), result.outputs.end());
            outputs = "returned=1 outputs=" + (ids.empty() ? std::string("-") : join_ints(ids, ","));
        }
        expect_line("end hooks=" + std::to_string(world.round) + " " + outputs +
                        " sunk=" + std::to_string(serving.sunk()) + " stopped=" + (serving.stopped() ? "1" : "0"),
                    "end line");
    }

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
        check(format_scenario(scenario) == header, "scenario " + std::to_string(scenario.index) + " rebuilds to its line");
        ++pos;
        compared += 1 + replay_scenario(scenario, lines, pos, world);  // the scenario line and its lines
        ++scenarios;
    }
    if (scenarios < kMinScenarios) {
        throw std::runtime_error("the fixture has " + std::to_string(scenarios) + " scenarios; at least " +
                                 std::to_string(kMinScenarios) + " are required");
    }
    std::cout << "cosmos_xenna serving: " << scenarios << " scenarios, " << compared
              << " fixture lines replayed, all identical\n";
    return compared;
}

// ---------------------------------------------------------------------------
// Deterministic checks
// ---------------------------------------------------------------------------

// A one-stage SERVING spec with the given queues (or none).
st::LoopPipelineSpec one_stage_serving_spec() {
    st::LoopPipelineSpec spec;
    spec.pipeline.config.execution_mode = sp::ExecutionMode::kServing;
    spec.pipeline.config.has_mode_specific = true;
    sp::StageSpec stage_spec;
    stage_spec.stage_class_name = "Cls0";
    stage_spec.has_slots_per_actor = true;
    stage_spec.slots_per_actor = 1;
    stage_spec.has_worker_max_lifetime_m = true;
    stage_spec.has_worker_restart_interval_m = true;
    stage_spec.has_num_setup_attempts_python = true;
    stage_spec.has_num_run_attempts_python = true;
    stage_spec.has_ignore_failures = true;
    stage_spec.has_reset_workers_on_failure = true;
    st::PipelineStageSpec stage;
    stage.spec = stage_spec;
    stage.stage_batch_size = 1;
    stage.required_resources.cpus = 1.0f;
    spec.pipeline.stages.push_back(stage);
    return spec;
}

sc::ClusterResources one_node_cluster(double cpus) {
    std::map<std::string, sc::NodeResources> node_map;
    node_map.emplace("n0", sc::NodeResources(sc::FixedUtil::from_num(0.0), sc::FixedUtil::from_num(cpus),
                                             std::vector<sc::GpuResources>(), "n0"));
    return sc::ClusterResources(std::move(node_map));
}

template <typename Fn>
std::string thrown_by(Fn fn) {
    try {
        fn();
    } catch (const std::invalid_argument&) {
        return "invalid_argument";
    } catch (const std::domain_error&) {  // a logic_error too, so it is caught first
        return "domain_error";
    } catch (const std::logic_error&) {
        return "logic_error";
    } catch (const std::exception&) {
        return "other";
    }
    return "none";
}

void check_serving_queues() {
    const sc::ClusterResources cluster = one_node_cluster(8.0);
    st::PyRandom rng(0);
    const st::LoopHooks hooks;

    // A SERVING run without serving_queues is refused at the source poll (upstream assert, line 699).
    {
        SimWorld world;
        world.reset(1, 1000, 0);
        sc::WorkerAllocator allocator(cluster);
        st::LoopPipelineSpec spec = one_stage_serving_spec();
        spec.input_data = {1};
        check(thrown_by([&]() { st::run_pipeline(spec, cluster, allocator, world, rng, hooks); }) ==
                  "invalid_argument",
              "SERVING without serving_queues is an argument error");
        check(world.round == 0, "the refusal happens at the first round (no round hook ran)");
    }

    // A ServingQueues with one side missing is refused before the loop starts.
    {
        SimWorld world;
        world.reset(1, 1000, 0);
        sc::WorkerAllocator allocator(cluster);
        ScriptedServing serving;
        serving.reset();
        st::ServingQueues half;
        half.source = &serving;
        st::LoopPipelineSpec spec = one_stage_serving_spec();
        spec.serving_queues = &half;
        check(thrown_by([&]() { st::run_pipeline(spec, cluster, allocator, world, rng, hooks); }) ==
                  "invalid_argument",
              "serving_queues without a sink is an argument error");
    }

    // The stop item alone ends a SERVING run before the first round hook: no round, no sink put.
    {
        SimWorld world;
        world.reset(1, 1000, 0);
        sc::WorkerAllocator allocator(cluster);
        ScriptedServing serving;
        serving.reset();
        Scenario none;
        none.arrive.clear();
        none.has_stop = true;
        none.stop = -1;
        long long next_value = 1;
        serving.push_round(none, -1, &next_value);
        st::ServingQueues queues;
        queues.source = &serving;
        queues.sink = &serving;
        st::LoopPipelineSpec spec = one_stage_serving_spec();
        spec.serving_queues = &queues;
        int hook_calls = 0;
        st::LoopHooks counting;
        counting.on_round_end = [&hook_calls](const st::RoundView&) { ++hook_calls; };
        const st::PipelineResult result = st::run_pipeline(spec, cluster, allocator, world, rng, counting);
        check(hook_calls == 0, "a stop item in the first poll ends the loop before the round hook");
        check(serving.stopped() && serving.sunk() == 0, "the stop item is consumed and nothing is sunk");
        check(!result.has_outputs, "with serving queues the outputs are not returned (return_last is off)");
    }
}

void run_unit_checks() {
    check_serving_queues();
}

}  // namespace

int main(int argc, char** argv) {
    if (argc != 2) {
        std::cerr << "usage: " << argv[0] << " <cosmos_serving_fixture.txt>\n";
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
    std::cout << "cosmos_xenna serving: checks passed\n";
    return 0;
}
