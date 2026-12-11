#ifndef CURATOR_BACKENDS_RENDEZVOUS_H
#define CURATOR_BACKENDS_RENDEZVOUS_H

// The port choice of an SPMD rendezvous, as upstream _get_rendevous_params_for_node makes it (cosmos-xenna
// ray_utils/actor_pool.py 384-391): up to 100 picks of a free port, the first one that is not already used on the
// node wins, and the 100th failure raises RuntimeError. The Ray runtime runs this on the node (ray_worker.cc,
// PickRendezvousPort), with the OS as pick_port; the function itself has no Ray or socket dependency.

#include <functional>
#include <set>

namespace curator {

// Calls pick_port (at most max_attempts times, in order) and returns the first port that is not in used_ports.
// Throws std::invalid_argument when max_attempts is below 1, and std::runtime_error (upstream's RuntimeError, line 391)
// when every pick was used. A pick is not called after a port has been accepted.
long long choose_rendezvous_port(const std::function<long long()>& pick_port, const std::set<long long>& used_ports,
                                 int max_attempts);

}  // namespace curator

#endif  // CURATOR_BACKENDS_RENDEZVOUS_H
