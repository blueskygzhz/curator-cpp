#include "curator/core/constants.h"

#include <string>

namespace curator {
namespace {
const long long default_ray_port_data = 6379;
const long long default_ray_dashboard_port_data = 8265;
const std::string default_ray_temp_dir_data = "/tmp/ray";
const long long default_ray_metrics_port_data = 8080;
const std::string default_ray_dashboard_host_data = "127.0.0.1";
const long long default_ray_client_server_port_data = 10001;
const long long default_ray_autoscaler_metric_port_data = 44217;
const long long default_ray_dashboard_metric_port_data = 44227;
const long long default_ray_serve_haproxy_metrics_port_data = 9101;
const long long default_ray_serve_haproxy_stats_port_data = 8404;
const long long default_ray_min_worker_port_data = 10002;
const long long default_ray_max_worker_port_data = 19999;
const long long ray_cluster_start_verification_timeout_data = 300;
const long long default_serve_port_data = 8000;
const long long default_serve_health_timeout_s_data = 300;
}  // namespace

long long default_ray_port() {
    return default_ray_port_data;
}

long long default_ray_dashboard_port() {
    return default_ray_dashboard_port_data;
}

const std::string& default_ray_temp_dir() {
    return default_ray_temp_dir_data;
}

long long default_ray_metrics_port() {
    return default_ray_metrics_port_data;
}

const std::string& default_ray_dashboard_host() {
    return default_ray_dashboard_host_data;
}

long long default_ray_client_server_port() {
    return default_ray_client_server_port_data;
}

long long default_ray_autoscaler_metric_port() {
    return default_ray_autoscaler_metric_port_data;
}

long long default_ray_dashboard_metric_port() {
    return default_ray_dashboard_metric_port_data;
}

long long default_ray_serve_haproxy_metrics_port() {
    return default_ray_serve_haproxy_metrics_port_data;
}

long long default_ray_serve_haproxy_stats_port() {
    return default_ray_serve_haproxy_stats_port_data;
}

long long default_ray_min_worker_port() {
    return default_ray_min_worker_port_data;
}

long long default_ray_max_worker_port() {
    return default_ray_max_worker_port_data;
}

long long ray_cluster_start_verification_timeout() {
    return ray_cluster_start_verification_timeout_data;
}

long long default_serve_port() {
    return default_serve_port_data;
}

long long default_serve_health_timeout_s() {
    return default_serve_health_timeout_s_data;
}

}  // namespace curator
