#include "curator/backends/rendezvous.h"

#include <stdexcept>

namespace curator {

long long choose_rendezvous_port(const std::function<long long()>& pick_port, const std::set<long long>& used_ports,
                                 int max_attempts) {
    if (max_attempts < 1) {
        throw std::invalid_argument("choose_rendezvous_port needs at least one attempt");
    }
    // for _ in range(100): port = portpicker.pick_unused_port(); if port not in already_used_ports: return (lines 387-390)
    for (int attempt = 0; attempt < max_attempts; ++attempt) {
        const long long port = pick_port();
        if (used_ports.count(port) == 0) {
            return port;
        }
    }
    // raise RuntimeError(...) (line 391)
    throw std::runtime_error("Unable to find available port for NCCL rendezvous");
}

}  // namespace curator
