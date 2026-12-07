#ifndef CURATOR_METRICS_CONSTANTS_H
#define CURATOR_METRICS_CONSTANTS_H

#include <string>

namespace curator {

// Port of nemo_curator/metrics/constants.py: Prometheus/Grafana config templates
// (format placeholders kept verbatim) and file/port constants. The default
// metrics path embeds os.getuid() upstream; the uid is a parameter here.

std::string default_nemo_curator_metrics_path(long long uid);
const std::string& grafana_version();
const std::string& prometheus_yaml_template();
const std::string& prometheus_port_file();
const std::string& prometheus_pid_file();
const std::string& grafana_port_file();
const std::string& grafana_pid_file();
const std::string& grafana_ini_template();
const std::string& grafana_dashboard_yaml_template();
const std::string& grafana_datasource_yaml_template();
long long default_prometheus_web_port();
long long default_grafana_web_port();

}  // namespace curator

#endif  // CURATOR_METRICS_CONSTANTS_H
