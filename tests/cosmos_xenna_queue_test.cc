// Replays tests/fixtures/cosmos_queue_fixture.txt against the C++ Queue port. The fixture is the
// output of the upstream cosmos-xenna 0.2.0 Queue run by tools/fixtures/cosmos_queue/gen_fixture.py.
// Each fixture line is "<op> => <result> | <state>". This test executes <op> on the C++ Queue, rebuilds
// the whole line with the same formatting, and requires it to match the fixture byte for byte.
//
// Usage: curator-cosmos-xenna-queue-tests <path to cosmos_queue_fixture.txt>

#include "curator/third_party/cosmos_xenna/pipelines/private/streaming_queue.h"

#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

using curator::cosmos_xenna::pipelines::streaming::NodeId;
using curator::cosmos_xenna::pipelines::streaming::ObjectHandle;
using curator::cosmos_xenna::pipelines::streaming::PyRandom;
using curator::cosmos_xenna::pipelines::streaming::python_int_true_divide;
using curator::cosmos_xenna::pipelines::streaming::Queue;
using curator::cosmos_xenna::pipelines::streaming::Task;

constexpr std::size_t kMinSteps = 200;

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

long long parse_int(const std::string& token) {
    if (token.empty()) {
        throw std::runtime_error("empty integer token");
    }
    errno = 0;
    char* end = nullptr;
    const long long value = std::strtoll(token.c_str(), &end, 10);
    if (errno != 0 || end == nullptr || *end != '\0') {
        throw std::runtime_error("bad integer token: " + token);
    }
    return value;
}

// <node> is None or 'name'.
NodeId parse_node(const std::string& token) {
    if (token == "None") {
        return NodeId::none();
    }
    if (token.size() < 2 || token.front() != '\'' || token.back() != '\'') {
        throw std::runtime_error("bad node token: " + token);
    }
    return NodeId::named(token.substr(1, token.size() - 2));
}

// <refs> is [] or [i,j,...].
std::vector<ObjectHandle> parse_refs(const std::string& token) {
    if (token.size() < 2 || token.front() != '[' || token.back() != ']') {
        throw std::runtime_error("bad refs token: " + token);
    }
    std::vector<ObjectHandle> refs;
    const std::string body = token.substr(1, token.size() - 2);
    if (body.empty()) {
        return refs;
    }
    for (const std::string& item : split(body, ',')) {
        refs.push_back(parse_int(item));
    }
    return refs;
}

std::string fmt_node(const NodeId& node) { return node.is_none() ? "None" : "'" + node.name() + "'"; }

std::string fmt_refs(const std::vector<ObjectHandle>& refs) {
    std::string out = "[";
    for (std::size_t i = 0; i < refs.size(); ++i) {
        if (i > 0) {
            out += ",";
        }
        out += std::to_string(refs[i]);
    }
    return out + "]";
}

// '%.17g' on both sides: identical doubles produce identical text.
std::string fmt_float(double value) {
    char buffer[64];
    std::snprintf(buffer, sizeof buffer, "%.17g", value);
    return buffer;
}

std::string fmt_task(const Task& task) {
    return "Task(task_data=" + fmt_refs(task.task_data) + ",origin_node_id=" + fmt_node(task.origin_node_id) + ")";
}

std::string fmt_state(const Queue& queue) {
    double avg = 0.0;
    const bool has_avg = queue.avg_samples_per_task(&avg);
    std::string entries;
    for (const Queue::NodeQueue& node : queue.by_node_id()) {
        if (!entries.empty()) {
            entries += ";";
        }
        const std::vector<ObjectHandle> refs(node.refs.begin(), node.refs.end());
        entries += fmt_node(node.node_id) + ":" + fmt_refs(refs);
    }
    return "len=" + std::to_string(queue.size()) + " bool=" + (queue ? "True" : "False") +
           " avg=" + (has_avg ? fmt_float(avg) : std::string("None")) + " by_node=[" + entries + "]";
}

// Executes one operation (the part of a fixture line before " => ") and returns its result text.
std::string execute(const std::string& op, Queue& queue, PyRandom& rng) {
    const std::vector<std::string> tok = split(op, ' ');
    const std::string& name = tok[0];
    if (name == "seed") {
        rng.seed(parse_int(tok.at(1)));
        return "None";
    }
    if (name == "draw") {
        return std::to_string(rng.getrandbits(static_cast<unsigned>(parse_int(tok.at(1)))));
    }
    if (name == "new") {
        try {
            queue = Queue(parse_int(tok.at(1)));
        } catch (const std::invalid_argument&) {
            return "ValueError";
        }
        return "None";
    }
    if (name == "add") {
        Task task;
        task.task_data = parse_refs(tok.at(2));
        task.origin_node_id = parse_node(tok.at(1));
        queue.add_task(task);
        return "None";
    }
    if (name == "get") {
        try {
            Task batch;
            if (!queue.maybe_get_batch(parse_int(tok.at(1)), rng, batch)) {
                return "None";
            }
            return fmt_task(batch);
        } catch (const std::invalid_argument&) {
            return "ValueError";
        }
    }
    if (name == "all") {
        return fmt_refs(queue.get_all_samples());
    }
    if (name == "div") {
        try {
            return fmt_float(python_int_true_divide(parse_int(tok.at(1)), parse_int(tok.at(2))));
        } catch (const std::domain_error&) {
            return "ZeroDivisionError";
        }
    }
    throw std::runtime_error("unknown op: " + op);
}

}  // namespace

int main(int argc, char** argv) {
    if (argc != 2) {
        std::cerr << "usage: " << argv[0] << " <cosmos_queue_fixture.txt>\n";
        return 2;
    }
    std::ifstream in(argv[1]);
    if (!in) {
        std::cerr << "cannot open fixture: " << argv[1] << "\n";
        return 2;
    }

    Queue queue(100);
    PyRandom rng;
    std::size_t line_no = 0;
    std::size_t steps = 0;
    std::size_t mismatches = 0;
    std::string line;
    while (std::getline(in, line)) {
        ++line_no;
        if (line.empty() || line[0] == '#') {
            continue;
        }
        const std::size_t sep = line.find(" => ");
        if (sep == std::string::npos) {
            std::cerr << "line " << line_no << ": missing ' => '\n";
            return 1;
        }
        const std::string op = line.substr(0, sep);
        const std::string result = execute(op, queue, rng);
        const std::string actual = op + " => " + result + " | " + fmt_state(queue);
        ++steps;
        if (actual != line) {
            if (mismatches < 10) {
                std::cerr << "line " << line_no << " differs\n  expected: " << line << "\n  actual:   " << actual
                          << "\n";
            }
            ++mismatches;
        }
    }

    if (mismatches != 0) {
        std::cerr << mismatches << " of " << steps << " steps differ\n";
        return 1;
    }
    if (steps < kMinSteps) {
        std::cerr << "fixture has only " << steps << " steps, expected at least " << kMinSteps << "\n";
        return 1;
    }
    std::cout << "cosmos_xenna queue: " << steps << " steps replayed, all identical\n";
    return 0;
}
