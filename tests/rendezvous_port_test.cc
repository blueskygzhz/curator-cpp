// Unit checks for choose_rendezvous_port (src/backends/rendezvous.cc), the port choice of an SPMD rendezvous: the
// retry rule of upstream _get_rendevous_params_for_node (cosmos-xenna ray_utils/actor_pool.py 387-391). The picks are
// scripted, so no socket or Ray runtime is needed.
//
// Each CHECK counts one assertion; the program prints how many ran and exits non-zero when one failed.

#include "curator/backends/rendezvous.h"

#include <cstddef>
#include <functional>
#include <iostream>
#include <set>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

int checks = 0;
int failures = 0;

#define CHECK(condition)                                                            \
    do {                                                                            \
        ++checks;                                                                   \
        if (!(condition)) {                                                         \
            ++failures;                                                             \
            std::cerr << __FILE__ << ":" << __LINE__ << ": check failed: " #condition \
                      << "\n";                                                      \
        }                                                                           \
    } while (0)

// A pick source that returns the scripted ports in order and counts its calls. Past the script it returns 0.
struct ScriptedPicks {
    std::vector<long long> script;
    std::size_t calls;

    long long operator()() {
        const long long port = calls < script.size() ? script[calls] : 0;
        ++calls;
        return port;
    }
};

// True when `action` throws the given exception type and the message contains `expected`.
template <typename Error, typename Action>
bool throws_with(Action action, const std::string& expected) {
    try {
        action();
    } catch (const Error& error) {
        return std::string(error.what()).find(expected) != std::string::npos;
    } catch (...) {
        return false;
    }
    return false;
}

void check_first_free_pick() {
    // The first pick is not used: it is the port, after one call (line 387-390).
    ScriptedPicks picks{{20101, 20102}, 0};
    const long long port = curator::choose_rendezvous_port(std::ref(picks), std::set<long long>(), 100);
    CHECK(port == 20101);
    CHECK(picks.calls == 1);
}

void check_skips_used_ports() {
    // Picks that are in the node's used ports are skipped, in order, until a free one (line 389).
    ScriptedPicks picks{{20101, 20102, 20103, 20104}, 0};
    const std::set<long long> used = {20101, 20102};
    const long long port = curator::choose_rendezvous_port(std::ref(picks), used, 100);
    CHECK(port == 20103);
    CHECK(picks.calls == 3);
}

void check_stops_after_accepting() {
    // The pick after the accepted one is not made: the number of calls is the position of the port.
    ScriptedPicks picks{{20101, 20102, 20103}, 0};
    const long long port = curator::choose_rendezvous_port(std::ref(picks), std::set<long long>({20101}), 100);
    CHECK(port == 20102);
    CHECK(picks.calls == 2);
}

void check_limit_is_inclusive() {
    // max_attempts counts the picks: the port on the last allowed pick is accepted.
    ScriptedPicks accepted_last{{1, 2, 3}, 0};
    CHECK(curator::choose_rendezvous_port(std::ref(accepted_last), std::set<long long>({1, 2}), 3) == 3);
    CHECK(accepted_last.calls == 3);

    // One pick fewer and the same port is not reached: RuntimeError after max_attempts failures.
    ScriptedPicks cut_short{{1, 2, 3}, 0};
    CHECK(throws_with<std::runtime_error>(
        [&]() { curator::choose_rendezvous_port(std::ref(cut_short), std::set<long long>({1, 2}), 2); },
        "Unable to find available port for NCCL rendezvous"));
    CHECK(cut_short.calls == 2);
}

void check_exhausted_after_limit() {
    // Every pick used: 100 picks (upstream's range(100)), then the RuntimeError (line 391).
    ScriptedPicks picks{std::vector<long long>(100, 20101), 0};
    CHECK(throws_with<std::runtime_error>(
        [&]() { curator::choose_rendezvous_port(std::ref(picks), std::set<long long>({20101}), 100); },
        "Unable to find available port for NCCL rendezvous"));
    CHECK(picks.calls == 100);
}

void check_rejects_zero_attempts() {
    ScriptedPicks picks{{20101}, 0};
    CHECK(throws_with<std::invalid_argument>(
        [&]() { curator::choose_rendezvous_port(std::ref(picks), std::set<long long>(), 0); }, "at least one attempt"));
    CHECK(picks.calls == 0);
}

}  // namespace

int main() {
    check_first_free_pick();
    check_skips_used_ports();
    check_stops_after_accepting();
    check_limit_is_inclusive();
    check_exhausted_after_limit();
    check_rejects_zero_attempts();
    if (failures != 0) {
        std::cerr << "curator-rendezvous-port-tests: " << failures << " of " << checks << " checks failed\n";
        return 1;
    }
    std::cout << "curator-rendezvous-port-tests: " << checks << " checks passed\n";
    return 0;
}
