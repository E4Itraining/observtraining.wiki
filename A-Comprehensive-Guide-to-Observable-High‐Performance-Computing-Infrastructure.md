# HPC Cluster Monitoring and Observability

## Introduction

High Performance Computing (HPC) presents unique observability challenges. Unlike traditional IT infrastructure where horizontal scaling and redundancy often mask individual failures, an HPC cluster demands granular visibility into every component. A single failing compute node can crash a simulation job that has been running for days or even weeks.

This article presents a comprehensive observability architecture tailored to HPC-specific constraints: massive scale, metric heterogeneity, workload criticality, and the need for minimal footprint on compute resources.


## 1. HPC-Specific Observability Challenges

### 1.1 Scale and Cardinality

A modern HPC cluster can comprise several thousand nodes, each equipped with multiple CPUs, GPUs, high-performance network interfaces, and storage systems. Metric cardinality explodes rapidly: with 1,000 nodes, 8 GPUs per node, and 50 metrics per GPU, you already reach 400,000 time series for GPUs alone.

### 1.2 Long-Running Job Criticality

Scientific or industrial simulations can run for days or even weeks. Interrupting such a job represents a considerable loss in compute time and energy. Early anomaly detection becomes crucial.

### 1.3 Layer Heterogeneity

Observability must simultaneously cover:
- **Hardware**: CPU, memory, GPU, temperature, power consumption
- **Network**: InfiniBand, high-performance Ethernet, latencies
- **Storage**: parallel file systems (Lustre, GPFS, BeeGFS)
- **Scheduler**: Slurm, PBS Pro, LSF
- **Applications**: scientific computing codes, ML/AI frameworks

### 1.4 Non-Intrusiveness Constraint

Every CPU cycle consumed by monitoring is a cycle stolen from computation. The observability infrastructure must have minimal footprint, typically less than 1% of resources.

## 2. Reference Architecture

### 2.1 Overview

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                         PRESENTATION LAYER                                   │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐  ┌─────────────────────┐ │
│  │   Grafana   │  │ Alertmanager│  │   Karma     │  │  Custom Dashboards  │ │
│  │ Dashboards  │  │   + PagerDuty│  │  (alerts)   │  │  (end users)        │ │
│  └─────────────┘  └─────────────┘  └─────────────┘  └─────────────────────┘ │
└─────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                         STORAGE & QUERY LAYER                                │
│  ┌───────────────────────────────────────────────────────────────────────┐  │
│  │                      VictoriaMetrics Cluster                          │  │
│  │  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐                   │  │
│  │  │  vminsert   │  │  vmstorage  │  │  vmselect   │                   │  │
│  │  │  (write)    │  │  (storage)  │  │  (query)    │                   │  │
│  │  └─────────────┘  └─────────────┘  └─────────────┘                   │  │
│  └───────────────────────────────────────────────────────────────────────┘  │
│                                                                              │
│  ┌─────────────────────────┐  ┌─────────────────────────────────────────┐   │
│  │         Loki            │  │              vmalert                    │   │
│  │  (centralized logs)     │  │         (alerting rules)                │   │
│  └─────────────────────────┘  └─────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                         AGGREGATION LAYER                                    │
│  ┌───────────────────────────────────────────────────────────────────────┐  │
│  │                    vmagent (per rack or group)                        │  │
│  │           Scraping, filtering, relabeling, remote_write              │  │
│  └───────────────────────────────────────────────────────────────────────┘  │
│                                                                              │
│  ┌─────────────────────────┐  ┌─────────────────────────────────────────┐   │
│  │       Promtail          │  │           Vector                        │   │
│  │   (log collection)      │  │    (unified alternative)                │   │
│  └─────────────────────────┘  └─────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                         COLLECTION LAYER (on each node)                      │
│                                                                              │
│  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐             │
│  │  node_exporter  │  │  dcgm_exporter  │  │  ipmi_exporter  │             │
│  │  (system)       │  │  (NVIDIA GPU)   │  │  (BMC/hardware) │             │
│  └─────────────────┘  └─────────────────┘  └─────────────────┘             │
│                                                                              │
│  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐             │
│  │ infiniband_exp  │  │ slurm_exporter  │  │ lustre_exporter │             │
│  │ (IB network)    │  │ (scheduler)     │  │ (storage)       │             │
│  └─────────────────┘  └─────────────────┘  └─────────────────┘             │
│                                                                              │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                    Process exporter / cgroups                        │   │
│  │              (per-job/user metrics)                                  │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────────────┘
```

### 2.2 Detailed Data Flow

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                                                                              │
│   COMPUTE NODE                      AGGREGATION              STORAGE         │
│                                                                              │
│   ┌─────────────┐                                                           │
│   │ node_exp    │─────┐                                                     │
│   │ :9100       │     │                                                     │
│   └─────────────┘     │                                                     │
│                       │         ┌─────────────┐       ┌─────────────┐       │
│   ┌─────────────┐     │         │             │       │             │       │
│   │ dcgm_exp    │─────┼────────▶│   vmagent   │──────▶│  vminsert   │       │
│   │ :9400       │     │  pull   │   (rack)    │ push  │             │       │
│   └─────────────┘     │         │             │       │             │       │
│                       │         └─────────────┘       └──────┬──────┘       │
│   ┌─────────────┐     │                                      │              │
│   │ ipmi_exp    │─────┘                                      ▼              │
│   │ :9290       │                                     ┌─────────────┐       │
│   └─────────────┘                                     │  vmstorage  │       │
│                                                       │  (cluster)  │       │
│   ┌─────────────┐         ┌─────────────┐            └─────────────┘       │
│   │ stdout/err  │────────▶│  Promtail   │────────────▶│    Loki     │       │
│   │ job logs    │         │             │             │             │       │
│   └─────────────┘         └─────────────┘             └─────────────┘       │
│                                                                              │
└──────────────────────────────────────────────────────────────────────────────┘
```

## 3. Collection Layer: Essential Exporters

### 3.1 System Metrics (node_exporter)

Prometheus's `node_exporter` remains the reference for basic system metrics. Recommended configuration for HPC:

```yaml
# node_exporter startup arguments
--collector.cpu
--collector.meminfo
--collector.diskstats
--collector.netdev
--collector.filesystem
--collector.loadavg
--collector.thermal_zone
--no-collector.wifi
--no-collector.nfs
--no-collector.mdadm
```

**Key metrics to monitor:**
- `node_cpu_seconds_total`: CPU usage by mode (user, system, iowait, idle)
- `node_memory_MemAvailable_bytes`: available memory
- `node_disk_io_time_seconds_total`: disk I/O time
- `node_network_receive_bytes_total`: network traffic

### 3.2 GPU Metrics (DCGM Exporter)

For NVIDIA GPU-equipped clusters, the DCGM (Data Center GPU Manager) Exporter provides detailed metrics:

```yaml
# Critical DCGM metrics for HPC
DCGM_FI_DEV_GPU_UTIL          # GPU utilization (%)
DCGM_FI_DEV_MEM_COPY_UTIL     # Memory bandwidth utilization
DCGM_FI_DEV_POWER_USAGE       # Power consumption (W)
DCGM_FI_DEV_GPU_TEMP          # GPU temperature (°C)
DCGM_FI_DEV_SM_CLOCK          # Current SM frequency
DCGM_FI_DEV_MEMORY_CLOCK      # Memory frequency
DCGM_FI_DEV_PCIE_TX_THROUGHPUT  # PCIe TX throughput
DCGM_FI_DEV_PCIE_RX_THROUGHPUT  # PCIe RX throughput
DCGM_FI_DEV_XID_ERRORS        # XID errors (critical!)
DCGM_FI_DEV_ECC_SBE_VOL_TOTAL # Single-bit ECC errors
DCGM_FI_DEV_ECC_DBE_VOL_TOTAL # Double-bit ECC errors (critical!)
```

**Recommended alerts:**
```yaml
- alert: GPUThrottling
  expr: DCGM_FI_DEV_GPU_TEMP > 83
  for: 5m
  annotations:
    summary: "GPU {{ $labels.gpu }} thermal throttling"

- alert: GPUMemoryErrors
  expr: increase(DCGM_FI_DEV_ECC_DBE_VOL_TOTAL[1h]) > 0
  annotations:
    summary: "Double-bit ECC errors detected on GPU {{ $labels.gpu }}"
    severity: critical
```

### 3.3 Hardware Metrics (IPMI Exporter)

The IPMI exporter queries BMCs (Baseboard Management Controllers) for low-level hardware metrics:

```yaml
# Essential IPMI metrics
ipmi_temperature_celsius{name="CPU1 Temp"}
ipmi_temperature_celsius{name="Inlet Temp"}
ipmi_fan_speed_rpm{name="Fan1"}
ipmi_power_watts{name="PSU1 Power"}
ipmi_voltage_volts{name="12V"}
ipmi_current_amperes{name="PSU1 Current"}
ipmi_sensor_state{name="CPU Status"}  # Discrete state
```

### 3.4 InfiniBand Metrics

For high-performance InfiniBand networks:

```yaml
# Critical InfiniBand metrics
infiniband_port_xmit_data_bytes_total
infiniband_port_rcv_data_bytes_total
infiniband_port_xmit_packets_total
infiniband_port_rcv_packets_total
infiniband_port_symbol_error_total      # Signal errors
infiniband_port_link_error_recovery_total
infiniband_port_link_downed_total       # Downed links
infiniband_port_rcv_constraint_errors_total
infiniband_port_link_integrity_errors_total
```

**Critical alert:**
```yaml
- alert: InfiniBandLinkFlapping
  expr: increase(infiniband_port_link_downed_total[10m]) > 2
  annotations:
    summary: "Unstable IB link on {{ $labels.instance }}"
    severity: critical
```

### 3.5 Slurm Metrics (Scheduler)

The `slurm_exporter` exposes scheduler metrics:

```yaml
# Essential Slurm metrics
slurm_node_state{state="idle|allocated|down|drain"}
slurm_job_state_total{state="running|pending|completing"}
slurm_partition_nodes_total
slurm_partition_cpus_total
slurm_scheduler_backfill_cycle_seconds
slurm_scheduler_queue_size
```

### 3.6 Lustre Metrics (Parallel Storage)

```yaml
# Client-side Lustre metrics
lustre_client_stats_read_bytes_total
lustre_client_stats_write_bytes_total
lustre_client_stats_ost_read_bytes_total{target="..."}
lustre_client_stats_ost_write_bytes_total{target="..."}
lustre_client_stats_llite_read_bytes_total
lustre_client_stats_llite_write_bytes_total

# Server-side Lustre metrics (OSS/MDS)
lustre_ost_stats_read_bytes_total
lustre_ost_stats_write_bytes_total
lustre_mdt_stats_open_total
lustre_mdt_stats_close_total
lustre_mdt_stats_getattr_total
```


## 4. Storage Architecture with VictoriaMetrics

### 4.1 Why VictoriaMetrics for HPC?

VictoriaMetrics presents several decisive advantages for HPC environments:

- **Exceptional compression**: 10x reduction compared to Prometheus
- **Ingestion performance**: several million samples/second
- **Fast queries**: optimized for queries over large time ranges
- **Long retention**: cost-effective for storing months/years of data
- **Prometheus compatibility**: native PromQL, drop-in replacement

### 4.2 Recommended Cluster Architecture

```
                    ┌─────────────────────────────────────────┐
                    │           Load Balancer                 │
                    │      (HAProxy / Nginx / Envoy)          │
                    └───────────────┬─────────────────────────┘
                                    │
                    ┌───────────────┼───────────────┐
                    │               │               │
                    ▼               ▼               ▼
            ┌───────────┐   ┌───────────┐   ┌───────────┐
            │ vminsert  │   │ vminsert  │   │ vminsert  │
            │    #1     │   │    #2     │   │    #3     │
            └─────┬─────┘   └─────┬─────┘   └─────┬─────┘
                  │               │               │
                  └───────────────┼───────────────┘
                                  │ (replication)
                  ┌───────────────┼───────────────┐
                  │               │               │
                  ▼               ▼               ▼
          ┌───────────┐   ┌───────────┐   ┌───────────┐
          │ vmstorage │   │ vmstorage │   │ vmstorage │
          │    #1     │   │    #2     │   │    #3     │
          │  (NVMe)   │   │  (NVMe)   │   │  (NVMe)   │
          └─────┬─────┘   └─────┬─────┘   └─────┬─────┘
                │               │               │
                └───────────────┼───────────────┘
                                │
                  ┌───────────────┼───────────────┐
                  │               │               │
                  ▼               ▼               ▼
          ┌───────────┐   ┌───────────┐   ┌───────────┐
          │ vmselect  │   │ vmselect  │   │ vmselect  │
          │    #1     │   │    #2     │   │    #3     │
          └───────────┘   └───────────┘   └───────────┘
                │               │               │
                └───────────────┼───────────────┘
                                │
                                ▼
                    ┌───────────────────────┐
                    │       Grafana         │
                    │      + vmalert        │
                    └───────────────────────┘
```

### 4.3 vmagent Configuration for HPC

```yaml
# vmagent.yml - Configuration for a 50-node rack
global:
  scrape_interval: 30s      # Collection/load trade-off
  scrape_timeout: 25s

scrape_configs:
  - job_name: 'node'
    file_sd_configs:
      - files:
          - '/etc/vmagent/targets/nodes/*.yml'
    relabel_configs:
      - source_labels: [__address__]
        regex: '(.+):.*'
        target_label: instance
        replacement: '${1}'
      - source_labels: [__meta_hostname]
        target_label: hostname
      - source_labels: [__meta_rack]
        target_label: rack

  - job_name: 'dcgm'
    file_sd_configs:
      - files:
          - '/etc/vmagent/targets/dcgm/*.yml'
    scrape_interval: 15s    # More frequent for GPUs
    metric_relabel_configs:
      - source_labels: [__name__]
        regex: 'DCGM_FI_DEV_(GPU_UTIL|MEM_COPY_UTIL|POWER_USAGE|GPU_TEMP|XID_ERRORS|ECC.*)'
        action: keep

  - job_name: 'ipmi'
    file_sd_configs:
      - files:
          - '/etc/vmagent/targets/ipmi/*.yml'
    scrape_interval: 60s    # IPMI is slow
    scrape_timeout: 55s

  - job_name: 'infiniband'
    static_configs:
      - targets: ['ib-switch-01:9683', 'ib-switch-02:9683']
    scrape_interval: 15s

  - job_name: 'slurm'
    static_configs:
      - targets: ['slurmctld:9100']
    scrape_interval: 30s

remote_write:
  - url: http://vminsert-lb:8480/insert/0/prometheus/api/v1/write
    queue_config:
      max_samples_per_send: 10000
      batch_send_deadline: 10s
      capacity: 50000
```

### 4.4 Sizing

For a 1,000-node cluster with GPUs:

| Component | Metrics/s | Storage/day | RAM | CPU |
|-----------|-----------|-------------|-----|-----|
| vmagent (x10) | 50k each | - | 2GB | 2 cores |
| vminsert (x3) | 500k total | - | 4GB | 4 cores |
| vmstorage (x3) | - | ~50GB each | 32GB | 8 cores |
| vmselect (x3) | - | - | 16GB | 8 cores |

---

## 5. Logs and Application Traces

### 5.1 Job Log Centralization

HPC jobs produce logs in stdout/stderr that are typically captured by the scheduler. To centralize them:

```yaml
# promtail.yml - Slurm log collection
server:
  http_listen_port: 9080
  grpc_listen_port: 0

positions:
  filename: /var/lib/promtail/positions.yaml

clients:
  - url: http://loki:3100/loki/api/v1/push
    batchwait: 1s
    batchsize: 1048576

scrape_configs:
  - job_name: slurm_jobs
    static_configs:
      - targets:
          - localhost
        labels:
          job: slurm_output
          __path__: /var/spool/slurm/slurm_output/*.out

    pipeline_stages:
      - regex:
          expression: '^(?P<timestamp>\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}).*JobId=(?P<job_id>\d+).*'
      - labels:
          job_id:
      - timestamp:
          source: timestamp
          format: '2006-01-02T15:04:05'

  - job_name: slurm_errors
    static_configs:
      - targets:
          - localhost
        labels:
          job: slurm_errors
          __path__: /var/spool/slurm/slurm_output/*.err
```

### 5.2 Metrics-Logs Correlation

The power of observability comes from correlation. In Grafana, configure links between dashboards:

```json
{
  "links": [
    {
      "title": "View job logs",
      "url": "/explore?orgId=1&left=%5B%22now-1h%22,%22now%22,%22Loki%22,%7B%22expr%22:%22%7Bjob_id%3D%5C%22${job_id}%5C%22%7D%22%7D%5D",
      "targetBlank": true
    }
  ]
}
```

## 6. Intelligent Alerting

### 6.1 HPC Alerting Strategy

HPC alerting should be oriented toward prevention rather than reaction. Alerts fall into three categories:

**Critical (immediate action)**: irreversible hardware errors, security
**Warning (planning)**: performance degradation, wear
**Information (analysis)**: statistical anomalies, trends

### 6.2 Recommended Alert Rules

```yaml
# vmalert-rules.yml
groups:
  - name: hpc_hardware_critical
    interval: 30s
    rules:
      - alert: NodeDown
        expr: up{job="node"} == 0
        for: 2m
        labels:
          severity: critical
        annotations:
          summary: "Node {{ $labels.instance }} unreachable"
          
      - alert: GPUDoublebitECC
        expr: increase(DCGM_FI_DEV_ECC_DBE_VOL_TOTAL[5m]) > 0
        labels:
          severity: critical
        annotations:
          summary: "Double-bit ECC error on GPU {{ $labels.gpu }}"
          description: "Remove node {{ $labels.instance }} immediately"

      - alert: InfiniBandLinkDown
        expr: infiniband_port_state != 4
        for: 1m
        labels:
          severity: critical
        annotations:
          summary: "IB link down on {{ $labels.instance }}"

  - name: hpc_performance_warning
    interval: 1m
    rules:
      - alert: GPUThermalThrottle
        expr: DCGM_FI_DEV_GPU_TEMP > 80
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "GPU {{ $labels.gpu }} approaching throttle threshold"
          
      - alert: MemoryPressure
        expr: (1 - node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes) > 0.95
        for: 10m
        labels:
          severity: warning
        annotations:
          summary: "High memory pressure on {{ $labels.instance }}"

      - alert: LustreClientSlow
        expr: rate(lustre_client_stats_read_bytes_total[5m]) < 100e6
        for: 15m
        labels:
          severity: warning
        annotations:
          summary: "Degraded Lustre performance on {{ $labels.instance }}"

  - name: hpc_anomaly_detection
    interval: 5m
    rules:
      - alert: NodePerformanceAnomaly
        expr: |
          (
            node_load1 / count without(cpu) (node_cpu_seconds_total{mode="idle"})
          ) > 2
          and
          (
            node_load1 / count without(cpu) (node_cpu_seconds_total{mode="idle"})
          ) > avg by (rack) (
            node_load1 / count without(cpu) (node_cpu_seconds_total{mode="idle"})
          ) * 1.5
        for: 30m
        labels:
          severity: info
        annotations:
          summary: "Abnormal load on {{ $labels.instance }} vs rack {{ $labels.rack }}"
```

### 6.3 Sick Node Detection

A crucial HPC pattern is detecting "sick" nodes — functional but underperforming:

```yaml
# Inter-node performance variance detection
- alert: NodeSickPerformance
  expr: |
    (
      rate(DCGM_FI_DEV_GPU_UTIL[5m]) 
      < 
      avg by (job_id) (rate(DCGM_FI_DEV_GPU_UTIL[5m])) * 0.7
    )
    and on (instance) 
    (
      rate(node_cpu_seconds_total{mode="idle"}[5m]) > 0.3
    )
  for: 15m
  labels:
    severity: warning
  annotations:
    summary: "Underperforming node {{ $labels.instance }} in job {{ $labels.job_id }}"
    description: "GPU utilization 30% below job average"
```

## 7. Some dashboards 

### 7.1 Cluster Overview Dashboard

```
┌─────────────────────────────────────────────────────────────────────────┐
│                      HPC CLUSTER OVERVIEW                               │
├─────────────────────────────────────────────────────────────────────────┤
│                                                                         │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐  ┌─────────────┐ │
│  │ Total Nodes  │  │  Nodes Up    │  │  Nodes Down  │  │ Active Jobs │ │
│  │    1024      │  │    1018      │  │      6       │  │     847     │ │
│  └──────────────┘  └──────────────┘  └──────────────┘  └─────────────┘ │
│                                                                         │
│  ┌─────────────────────────────────────────────────────────────────┐   │
│  │                    Cluster CPU Utilization (%)                   │   │
│  │  ████████████████████████████████████░░░░░░░░░░░░░░  78.3%      │   │
│  └─────────────────────────────────────────────────────────────────┘   │
│                                                                         │
│  ┌─────────────────────────────────────────────────────────────────┐   │
│  │                    Cluster GPU Utilization (%)                   │   │
│  │  ██████████████████████████████████████████████░░░░  89.1%      │   │
│  └─────────────────────────────────────────────────────────────────┘   │
│                                                                         │
│  ┌─────────────────────────────┐  ┌─────────────────────────────────┐  │
│  │    Node Status by Rack     │  │     Power Consumption (kW)      │  │
│  │                             │  │                                 │  │
│  │  Rack01: ████████████ 98%  │  │         ┌────────────┐         │  │
│  │  Rack02: ███████████░ 95%  │  │    2.4MW│            │          │  │
│  │  Rack03: ████████████ 100% │  │         │    ████    │          │  │
│  │  Rack04: █████████░░░ 88%  │  │    2.0MW│    ████    │          │  │
│  │  Rack05: ████████████ 99%  │  │         │    ████    │          │  │
│  │  Rack06: ███████░░░░░ 72%  │  │    1.6MW│    ████    │          │  │
│  │                             │  │         └────────────┘         │  │
│  └─────────────────────────────┘  └─────────────────────────────────┘  │
│                                                                         │
│  ┌─────────────────────────────────────────────────────────────────┐   │
│  │              InfiniBand Aggregate Throughput (TB/s)              │   │
│  │                                                                   │   │
│  │     12TB/s ─────────────────────────────────                     │   │
│  │                    ╱╲    ╱╲        ╱╲                            │   │
│  │     8TB/s  ───────╱──╲──╱──╲──────╱──╲───────                    │   │
│  │                  ╱    ╲╱    ╲    ╱    ╲                          │   │
│  │     4TB/s  ─────╱────────────╲──╱──────╲─────                    │   │
│  │                                                                   │   │
│  │            00:00   06:00   12:00   18:00   24:00                 │   │
│  └─────────────────────────────────────────────────────────────────┘   │
│                                                                         │
└─────────────────────────────────────────────────────────────────────────┘
```

### 7.2 GPU Deep-Dive Dashboard

```
┌─────────────────────────────────────────────────────────────────────────┐
│                         GPU MONITORING                                   │
│  [Select Node: node-0042 ▼]  [Select GPU: All GPUs ▼]                   │
├─────────────────────────────────────────────────────────────────────────┤
│                                                                         │
│  ┌─────────────────────────────────────────────────────────────────┐   │
│  │              GPU Utilization per GPU (%)                         │   │
│  │  GPU0: ██████████████████████████████████████████████ 94%       │   │
│  │  GPU1: █████████████████████████████████████████████░ 91%       │   │
│  │  GPU2: ████████████████████████████████████████████░░ 88%       │   │
│  │  GPU3: ██████████████████████████████████████████████ 95%       │   │
│  │  GPU4: ███████████████████████████████████████░░░░░░░ 78%       │   │
│  │  GPU5: ██████████████████████████████████████████████ 93%       │   │
│  │  GPU6: █████████████████████████████████████████████░ 90%       │   │
│  │  GPU7: ████████████████████████████████████████████░░ 89%       │   │
│  └─────────────────────────────────────────────────────────────────┘   │
│                                                                         │
│  ┌───────────────────────────────┐  ┌───────────────────────────────┐  │
│  │    Temperature (°C)           │  │    Power Draw (W)             │  │
│  │                               │  │                               │  │
│  │  85°C  ─ ─ ─ ─ ─ ─ THROTTLE  │  │  400W ─ ─ ─ ─ ─ ─ TDP        │  │
│  │     ╱╲   ╱╲                   │  │      ╱╲   ╱╲                  │  │
│  │  70°C ╱──╲─╱──╲───────────   │  │  350W╱──╲─╱──╲────────────   │  │
│  │      ╱    ╲                   │  │     ╱    ╲                    │  │
│  │  55°C ────────────────────   │  │  300W────────────────────    │  │
│  │                               │  │                               │  │
│  └───────────────────────────────┘  └───────────────────────────────┘  │
│                                                                         │
│  ┌───────────────────────────────┐  ┌───────────────────────────────┐  │
│  │    Memory Utilization         │  │    ECC Errors (cumulative)    │  │
│  │                               │  │                               │  │
│  │  80GB  ─ ─ ─ ─ ─ ─ TOTAL     │  │  Single-bit: 12               │  │
│  │       ███████████████████    │  │  Double-bit: 0  ✓             │  │
│  │  60GB ███████████████████    │  │                               │  │
│  │       ███████████████████    │  │  Last error: 3 days ago       │  │
│  │  40GB ███████████████████    │  │  Affected GPU: GPU4           │  │
│  │       ███████████████████    │  │                               │  │
│  │                               │  │                               │  │
│  └───────────────────────────────┘  └───────────────────────────────┘  │
│                                                                         │
└─────────────────────────────────────────────────────────────────────────┘
```

## 8. Slurm Integration

### 8.1 Integration Architecture

```
┌─────────────────────────────────────────────────────────────────────────┐
│                     SLURM + OBSERVABILITY INTEGRATION                    │
│                                                                         │
│   ┌─────────────────┐                                                   │
│   │    slurmctld    │◄─────────────┐                                   │
│   │  (controller)   │              │                                   │
│   └────────┬────────┘              │                                   │
│            │                       │                                   │
│            ▼                       │                                   │
│   ┌─────────────────┐      ┌──────┴──────┐                             │
│   │ slurm_exporter  │      │   Prolog    │                             │
│   │   (metrics)     │      │  + Epilog   │                             │
│   └────────┬────────┘      │  (scripts)  │                             │
│            │               └──────┬──────┘                             │
│            │                      │                                    │
│            ▼                      ▼                                    │
│   ┌─────────────────┐      ┌─────────────────┐                         │
│   │    vmagent      │      │  Job metadata   │                         │
│   │                 │◄─────│  annotation     │                         │
│   └────────┬────────┘      └─────────────────┘                         │
│            │                                                            │
│            ▼                                                            │
│   ┌─────────────────────────────────────────────────────────────────┐  │
│   │                      VictoriaMetrics                             │  │
│   │                                                                   │  │
│   │   Metrics enriched with:                                         │  │
│   │   - job_id, job_name, user, partition, account                   │  │
│   │   - Job start/end for correlation                                │  │
│   │                                                                   │  │
│   └─────────────────────────────────────────────────────────────────┘  │
│                                                                         │
└─────────────────────────────────────────────────────────────────────────┘
```

### 8.2 Prolog/Epilog Scripts for Annotation

```bash
#!/bin/bash
# /etc/slurm/prolog.d/prometheus-annotate.sh

# Create job start annotation
curl -X POST "http://vminsert:8480/insert/0/prometheus/api/v1/import/prometheus" \
  --data-binary "slurm_job_event{job_id=\"${SLURM_JOB_ID}\",user=\"${SLURM_JOB_USER}\",partition=\"${SLURM_JOB_PARTITION}\",event=\"start\"} $(date +%s)000"

# Add dynamic labels to vmagent via target file
cat > /etc/vmagent/targets/job_${SLURM_JOB_ID}.yml << EOF
- targets:
  - localhost:9100
  labels:
    job_id: "${SLURM_JOB_ID}"
    job_name: "${SLURM_JOB_NAME}"
    user: "${SLURM_JOB_USER}"
    partition: "${SLURM_JOB_PARTITION}"
    account: "${SLURM_JOB_ACCOUNT}"
EOF
```

```bash
#!/bin/bash
# /etc/slurm/epilog.d/prometheus-cleanup.sh

# Job end annotation
curl -X POST "http://vminsert:8480/insert/0/prometheus/api/v1/import/prometheus" \
  --data-binary "slurm_job_event{job_id=\"${SLURM_JOB_ID}\",event=\"end\"} $(date +%s)000"

# Clean up target file
rm -f /etc/vmagent/targets/job_${SLURM_JOB_ID}.yml
```

### 8.3 Job-Oriented PromQL Queries

```promql
# Average GPU consumption per job
avg by (job_id, user) (
  DCGM_FI_DEV_GPU_UTIL{job_id!=""}
)

# Energy efficiency per user (approximate GFLOPS/W)
sum by (user) (rate(DCGM_FI_DEV_GPU_UTIL[1h])) 
/ 
sum by (user) (DCGM_FI_DEV_POWER_USAGE)

# Jobs with poor GPU utilization
avg by (job_id, job_name) (DCGM_FI_DEV_GPU_UTIL) < 50
and on (job_id)
(time() - slurm_job_start_time > 3600)

# Average queue wait time per partition
avg by (partition) (
  slurm_job_pending_time_seconds
)
```

## 9. Best Practices and Recommendations

### 9.1 Performance and Scalability

1. **Adaptive scrape interval**: 15s for GPUs, 30s for system, 60s for IPMI
2. **Edge aggregation**: use vmagent per rack to reduce traffic
3. **Downsampling**: configure differentiated retention rules (raw 7d, 1m avg 30d, 1h avg 1y)
4. **Cardinality**: limit dynamic labels, avoid high-cardinality labels like `command`

### 9.2 Reliability

1. **High availability**: deploy vminsert/vmselect in active-active mode
2. **Replication**: configure `-replicationFactor=2` on vmstorage
3. **Backups**: daily snapshot of vmstorage data
4. **Monitoring the monitoring**: monitor the stack itself (meta-monitoring)

### 9.3 Security

1. **Authentication**: mTLS between components, OAuth2 for Grafana
2. **Network isolation**: dedicated network for metrics (not on IB network)
3. **Grafana RBAC**: team/project-specific dashboards
4. **Audit**: access logs for sensitive data (per-user consumption)

### 9.4 Organization

1. **Hierarchical dashboards**: Overview → Rack → Node → GPU
2. **Actionable alerts**: each alert should have an associated procedure
3. **Documentation**: maintain a wiki with metrics and their meaning
4. **Periodic review**: analyze trends monthly

## 10. Conclusion

HPC cluster observability requires a specific approach that combines:
- Multi-layer collection (hardware → application)
- Storage infrastructure capable of handling cardinality and long retention
- Prevention-oriented alerting to avoid job losses
- Tight integration with the scheduler to contextualize metrics

VictoriaMetrics, coupled with specialized Prometheus exporters, offers a robust and performant solution to meet these challenges. Investment in comprehensive observability pays off quickly: early failure detection, resource utilization optimization, and reduced time lost on failed jobs.

## Appendix: Deployment Checklist

- [ ] Exporters deployed on all nodes (node, dcgm, ipmi)
- [ ] vmagent configured with adaptive scraping
- [ ] VictoriaMetrics cluster sized and replicated
- [ ] Loki deployed for job logs
- [ ] Alertmanager configured with escalation
- [ ] Grafana dashboards created and tested
- [ ] Slurm prolog/epilog scripts in place
- [ ] Alert runbook documentation
- [ ] Backup and disaster recovery tested
- [ ] Operations team training completed

*Article written as part of the Monitoring360 Program - Industrial Observability*

*For more information on VictoriaMetrics training and HPC observability, contact Erythix / Aureonis.*
