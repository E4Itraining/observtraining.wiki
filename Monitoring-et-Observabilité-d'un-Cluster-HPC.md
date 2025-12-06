 
## Guide complet pour une infrastructure de calcul haute performance observable

---

## Introduction

Le High Performance Computing (HPC) représente un défi unique en matière d'observabilité. Contrairement aux infrastructures IT classiques où la scalabilité horizontale et la redondance masquent souvent les défaillances individuelles, un cluster HPC exige une visibilité granulaire sur chaque composant. Un nœud de calcul défaillant peut faire échouer un job de simulation qui tourne depuis plusieurs jours, voire plusieurs semaines.

Cet article présente une architecture d'observabilité complète, adaptée aux contraintes spécifiques du HPC : échelle massive, hétérogénéité des métriques, criticité des workloads, et nécessité d'une empreinte minimale sur les ressources de calcul.

---

## 1. Les défis spécifiques de l'observabilité HPC

### 1.1 Échelle et cardinalité

Un cluster HPC moderne peut compter plusieurs milliers de nœuds, chacun équipé de multiples CPU, GPU, interfaces réseau haute performance et systèmes de stockage. La cardinalité des métriques explose rapidement : avec 1000 nœuds, 8 GPU par nœud et 50 métriques par GPU, on atteint déjà 400 000 séries temporelles rien que pour les GPU.

### 1.2 Criticité des jobs longs

Les simulations scientifiques ou industrielles peuvent s'exécuter pendant des jours, voire des semaines. L'interruption d'un tel job représente une perte considérable en temps de calcul et en énergie. La détection précoce des anomalies devient cruciale.

### 1.3 Hétérogénéité des couches

L'observabilité doit couvrir simultanément :
- **Hardware** : CPU, mémoire, GPU, température, consommation électrique
- **Réseau** : InfiniBand, Ethernet haute performance, latences
- **Stockage** : systèmes de fichiers parallèles (Lustre, GPFS, BeeGFS)
- **Ordonnanceur** : Slurm, PBS Pro, LSF
- **Applications** : codes de calcul scientifique, frameworks ML/AI

### 1.4 Contrainte de non-intrusivité

Chaque cycle CPU consommé par le monitoring est un cycle volé au calcul. L'infrastructure d'observabilité doit avoir une empreinte minimale, typiquement inférieure à 1% des ressources.

---

## 2. Architecture de référence

### 2.1 Vue d'ensemble

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                         COUCHE PRÉSENTATION                                  │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐  ┌─────────────────────┐ │
│  │   Grafana   │  │ Alertmanager│  │   Karma     │  │  Dashboards custom  │ │
│  │ Dashboards  │  │   + PagerDuty│  │  (alertes)  │  │  (utilisateurs)     │ │
│  └─────────────┘  └─────────────┘  └─────────────┘  └─────────────────────┘ │
└─────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                         COUCHE STOCKAGE & QUERY                              │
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
│  │    (logs centralisés)   │  │         (règles d'alerte)               │   │
│  └─────────────────────────┘  └─────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                         COUCHE AGRÉGATION                                    │
│  ┌───────────────────────────────────────────────────────────────────────┐  │
│  │                    vmagent (par rack ou groupe)                       │  │
│  │           Scraping, filtrage, relabeling, remote_write               │  │
│  └───────────────────────────────────────────────────────────────────────┘  │
│                                                                              │
│  ┌─────────────────────────┐  ┌─────────────────────────────────────────┐   │
│  │       Promtail          │  │           Vector                        │   │
│  │   (collecte logs)       │  │    (alternative unifiée)                │   │
│  └─────────────────────────┘  └─────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                         COUCHE COLLECTE (sur chaque nœud)                    │
│                                                                              │
│  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐             │
│  │  node_exporter  │  │  dcgm_exporter  │  │  ipmi_exporter  │             │
│  │  (système)      │  │  (GPU NVIDIA)   │  │  (BMC/hardware) │             │
│  └─────────────────┘  └─────────────────┘  └─────────────────┘             │
│                                                                              │
│  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐             │
│  │ infiniband_exp  │  │ slurm_exporter  │  │ lustre_exporter │             │
│  │ (réseau IB)     │  │ (ordonnanceur)  │  │ (stockage)      │             │
│  └─────────────────┘  └─────────────────┘  └─────────────────┘             │
│                                                                              │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                    Process exporter / cgroups                        │   │
│  │              (métriques par job/utilisateur)                         │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────────────┘
```

### 2.2 Flux de données détaillé

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                                                                              │
│   NŒUD DE CALCUL                    AGRÉGATION              STOCKAGE        │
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

---

## 3. Couche de collecte : les exporters essentiels

### 3.1 Métriques système (node_exporter)

Le `node_exporter` de Prometheus reste la référence pour les métriques système de base. Configuration recommandée pour HPC :

```yaml
# Arguments de démarrage node_exporter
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

**Métriques clés à surveiller :**
- `node_cpu_seconds_total` : utilisation CPU par mode (user, system, iowait, idle)
- `node_memory_MemAvailable_bytes` : mémoire disponible
- `node_disk_io_time_seconds_total` : temps I/O disque
- `node_network_receive_bytes_total` : trafic réseau

### 3.2 Métriques GPU (DCGM Exporter)

Pour les clusters équipés de GPU NVIDIA, le DCGM (Data Center GPU Manager) Exporter fournit des métriques détaillées :

```yaml
# Métriques DCGM critiques pour HPC
DCGM_FI_DEV_GPU_UTIL          # Utilisation GPU (%)
DCGM_FI_DEV_MEM_COPY_UTIL     # Utilisation bande passante mémoire
DCGM_FI_DEV_POWER_USAGE       # Consommation électrique (W)
DCGM_FI_DEV_GPU_TEMP          # Température GPU (°C)
DCGM_FI_DEV_SM_CLOCK          # Fréquence SM actuelle
DCGM_FI_DEV_MEMORY_CLOCK      # Fréquence mémoire
DCGM_FI_DEV_PCIE_TX_THROUGHPUT  # Débit PCIe TX
DCGM_FI_DEV_PCIE_RX_THROUGHPUT  # Débit PCIe RX
DCGM_FI_DEV_XID_ERRORS        # Erreurs XID (critiques!)
DCGM_FI_DEV_ECC_SBE_VOL_TOTAL # Erreurs ECC single-bit
DCGM_FI_DEV_ECC_DBE_VOL_TOTAL # Erreurs ECC double-bit (critiques!)
```

**Alertes recommandées :**
```yaml
- alert: GPUThrottling
  expr: DCGM_FI_DEV_GPU_TEMP > 83
  for: 5m
  annotations:
    summary: "GPU {{ $labels.gpu }} en throttling thermique"

- alert: GPUMemoryErrors
  expr: increase(DCGM_FI_DEV_ECC_DBE_VOL_TOTAL[1h]) > 0
  annotations:
    summary: "Erreurs ECC double-bit détectées sur GPU {{ $labels.gpu }}"
    severity: critical
```

### 3.3 Métriques Hardware (IPMI Exporter)

L'IPMI exporter interroge les BMC (Baseboard Management Controller) pour obtenir les métriques hardware bas niveau :

```yaml
# Métriques IPMI essentielles
ipmi_temperature_celsius{name="CPU1 Temp"}
ipmi_temperature_celsius{name="Inlet Temp"}
ipmi_fan_speed_rpm{name="Fan1"}
ipmi_power_watts{name="PSU1 Power"}
ipmi_voltage_volts{name="12V"}
ipmi_current_amperes{name="PSU1 Current"}
ipmi_sensor_state{name="CPU Status"}  # État discret
```

### 3.4 Métriques InfiniBand

Pour les réseaux haute performance InfiniBand :

```yaml
# Métriques InfiniBand critiques
infiniband_port_xmit_data_bytes_total
infiniband_port_rcv_data_bytes_total
infiniband_port_xmit_packets_total
infiniband_port_rcv_packets_total
infiniband_port_symbol_error_total      # Erreurs de signal
infiniband_port_link_error_recovery_total
infiniband_port_link_downed_total       # Liens tombés
infiniband_port_rcv_constraint_errors_total
infiniband_port_link_integrity_errors_total
```

**Alerte critique :**
```yaml
- alert: InfiniBandLinkFlapping
  expr: increase(infiniband_port_link_downed_total[10m]) > 2
  annotations:
    summary: "Lien IB instable sur {{ $labels.instance }}"
    severity: critical
```

### 3.5 Métriques Slurm (Ordonnanceur)

Le `slurm_exporter` expose les métriques de l'ordonnanceur :

```yaml
# Métriques Slurm essentielles
slurm_node_state{state="idle|allocated|down|drain"}
slurm_job_state_total{state="running|pending|completing"}
slurm_partition_nodes_total
slurm_partition_cpus_total
slurm_scheduler_backfill_cycle_seconds
slurm_scheduler_queue_size
```

### 3.6 Métriques Lustre (Stockage parallèle)

```yaml
# Métriques Lustre côté client
lustre_client_stats_read_bytes_total
lustre_client_stats_write_bytes_total
lustre_client_stats_ost_read_bytes_total{target="..."}
lustre_client_stats_ost_write_bytes_total{target="..."}
lustre_client_stats_llite_read_bytes_total
lustre_client_stats_llite_write_bytes_total

# Métriques Lustre côté serveur (OSS/MDS)
lustre_ost_stats_read_bytes_total
lustre_ost_stats_write_bytes_total
lustre_mdt_stats_open_total
lustre_mdt_stats_close_total
lustre_mdt_stats_getattr_total
```

---

## 4. Architecture de stockage avec VictoriaMetrics

### 4.1 Pourquoi VictoriaMetrics pour le HPC ?

VictoriaMetrics présente plusieurs avantages décisifs pour les environnements HPC :

- **Compression exceptionnelle** : réduction de 10x par rapport à Prometheus
- **Performances d'ingestion** : plusieurs millions de samples/seconde
- **Requêtes rapides** : optimisé pour les requêtes sur de larges plages temporelles
- **Rétention longue** : économique pour conserver des mois/années de données
- **Compatibilité Prometheus** : PromQL natif, drop-in replacement

### 4.2 Architecture cluster recommandée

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

### 4.3 Configuration vmagent pour HPC

```yaml
# vmagent.yml - Configuration pour un rack de 50 nœuds
global:
  scrape_interval: 30s      # Compromis collecte/charge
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
    scrape_interval: 15s    # Plus fréquent pour les GPU
    metric_relabel_configs:
      - source_labels: [__name__]
        regex: 'DCGM_FI_DEV_(GPU_UTIL|MEM_COPY_UTIL|POWER_USAGE|GPU_TEMP|XID_ERRORS|ECC.*)'
        action: keep

  - job_name: 'ipmi'
    file_sd_configs:
      - files:
          - '/etc/vmagent/targets/ipmi/*.yml'
    scrape_interval: 60s    # IPMI est lent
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

### 4.4 Dimensionnement

Pour un cluster de 1000 nœuds avec GPU :

| Composant | Métriques/s | Stockage/jour | RAM | CPU |
|-----------|-------------|---------------|-----|-----|
| vmagent (x10) | 50k chacun | - | 2GB | 2 cores |
| vminsert (x3) | 500k total | - | 4GB | 4 cores |
| vmstorage (x3) | - | ~50GB chacun | 32GB | 8 cores |
| vmselect (x3) | - | - | 16GB | 8 cores |

---

## 5. Logs et traces applicatifs

### 5.1 Centralisation des logs de jobs

Les jobs HPC produisent des logs dans stdout/stderr qui sont généralement capturés par l'ordonnanceur. Pour les centraliser :

```yaml
# promtail.yml - Collecte des logs Slurm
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

### 5.2 Corrélation métriques-logs

La puissance de l'observabilité vient de la corrélation. Dans Grafana, configurez des liens entre dashboards :

```json
{
  "links": [
    {
      "title": "Voir les logs du job",
      "url": "/explore?orgId=1&left=%5B%22now-1h%22,%22now%22,%22Loki%22,%7B%22expr%22:%22%7Bjob_id%3D%5C%22${job_id}%5C%22%7D%22%7D%5D",
      "targetBlank": true
    }
  ]
}
```

---

## 6. Alerting intelligent

### 6.1 Stratégie d'alerting HPC

L'alerting HPC doit être orienté vers la prévention plutôt que la réaction. Les alertes se classent en trois catégories :

**Critiques (action immédiate)** : erreurs matérielles irréversibles, sécurité
**Avertissements (planification)** : dégradation de performance, usure
**Information (analyse)** : anomalies statistiques, tendances

### 6.2 Règles d'alerte recommandées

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
          summary: "Nœud {{ $labels.instance }} inaccessible"
          
      - alert: GPUDoublebitECC
        expr: increase(DCGM_FI_DEV_ECC_DBE_VOL_TOTAL[5m]) > 0
        labels:
          severity: critical
        annotations:
          summary: "Erreur ECC double-bit sur GPU {{ $labels.gpu }}"
          description: "Retirer le nœud {{ $labels.instance }} immédiatement"

      - alert: InfiniBandLinkDown
        expr: infiniband_port_state != 4
        for: 1m
        labels:
          severity: critical
        annotations:
          summary: "Lien IB down sur {{ $labels.instance }}"

  - name: hpc_performance_warning
    interval: 1m
    rules:
      - alert: GPUThermalThrottle
        expr: DCGM_FI_DEV_GPU_TEMP > 80
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "GPU {{ $labels.gpu }} en approche throttling"
          
      - alert: MemoryPressure
        expr: (1 - node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes) > 0.95
        for: 10m
        labels:
          severity: warning
        annotations:
          summary: "Pression mémoire élevée sur {{ $labels.instance }}"

      - alert: LustreClientSlow
        expr: rate(lustre_client_stats_read_bytes_total[5m]) < 100e6
        for: 15m
        labels:
          severity: warning
        annotations:
          summary: "Performance Lustre dégradée sur {{ $labels.instance }}"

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
          summary: "Charge anormale sur {{ $labels.instance }} vs rack {{ $labels.rack }}"
```

### 6.3 Détection de nœuds dégradés

Un pattern crucial en HPC est la détection des nœuds "sick" — fonctionnels mais sous-performants :

```yaml
# Détection de variance de performance inter-nœuds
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
    summary: "Nœud {{ $labels.instance }} sous-performant dans le job {{ $labels.job_id }}"
    description: "GPU utilization 30% inférieure à la moyenne du job"
```

---

## 7. Dashboards Grafana

### 7.1 Dashboard Overview Cluster

```
┌─────────────────────────────────────────────────────────────────────────┐
│                      HPC CLUSTER OVERVIEW                               │
├─────────────────────────────────────────────────────────────────────────┤
│                                                                         │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐  ┌─────────────┐ │
│  │ Nodes Total  │  │  Nodes Up    │  │  Nodes Down  │  │ Jobs Active │ │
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

### 7.2 Dashboard GPU Deep-Dive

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

---

## 8. Intégration avec Slurm

### 8.1 Architecture d'intégration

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
│   │   (métriques)   │      │  + Epilog   │                             │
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
│   │   Métriques enrichies avec:                                      │  │
│   │   - job_id, job_name, user, partition, account                   │  │
│   │   - Début/fin de job pour corrélation                           │  │
│   │                                                                   │  │
│   └─────────────────────────────────────────────────────────────────┘  │
│                                                                         │
└─────────────────────────────────────────────────────────────────────────┘
```

### 8.2 Scripts Prolog/Epilog pour annotation

```bash
#!/bin/bash
# /etc/slurm/prolog.d/prometheus-annotate.sh

# Créer une annotation de début de job
curl -X POST "http://vminsert:8480/insert/0/prometheus/api/v1/import/prometheus" \
  --data-binary "slurm_job_event{job_id=\"${SLURM_JOB_ID}\",user=\"${SLURM_JOB_USER}\",partition=\"${SLURM_JOB_PARTITION}\",event=\"start\"} $(date +%s)000"

# Ajouter des labels dynamiques au vmagent via fichier target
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

# Annotation de fin de job
curl -X POST "http://vminsert:8480/insert/0/prometheus/api/v1/import/prometheus" \
  --data-binary "slurm_job_event{job_id=\"${SLURM_JOB_ID}\",event=\"end\"} $(date +%s)000"

# Nettoyer le fichier target
rm -f /etc/vmagent/targets/job_${SLURM_JOB_ID}.yml
```

### 8.3 Requêtes PromQL orientées job

```promql
# Consommation GPU moyenne par job
avg by (job_id, user) (
  DCGM_FI_DEV_GPU_UTIL{job_id!=""}
)

# Efficacité énergétique par utilisateur (GFLOPS/W approximatif)
sum by (user) (rate(DCGM_FI_DEV_GPU_UTIL[1h])) 
/ 
sum by (user) (DCGM_FI_DEV_POWER_USAGE)

# Jobs avec mauvaise utilisation GPU
avg by (job_id, job_name) (DCGM_FI_DEV_GPU_UTIL) < 50
and on (job_id)
(time() - slurm_job_start_time > 3600)

# Temps d'attente moyen en queue par partition
avg by (partition) (
  slurm_job_pending_time_seconds
)
```

---

## 9. Bonnes pratiques et recommandations

### 9.1 Performance et scalabilité

1. **Scrape interval adaptatif** : 15s pour les GPU, 30s pour le système, 60s pour IPMI
2. **Agrégation au plus près** : utiliser vmagent par rack pour réduire le trafic
3. **Downsampling** : configurer des règles de rétention différenciées (raw 7j, 1m avg 30j, 1h avg 1an)
4. **Cardinalité** : limiter les labels dynamiques, éviter les labels à haute cardinalité comme `command`

### 9.2 Fiabilité

1. **Haute disponibilité** : déployer vminsert/vmselect en mode actif-actif
2. **Réplication** : configurer `-replicationFactor=2` sur vmstorage
3. **Backups** : snapshot quotidien des données vmstorage
4. **Monitoring du monitoring** : surveiller la stack elle-même (meta-monitoring)

### 9.3 Sécurité

1. **Authentification** : mTLS entre composants, OAuth2 pour Grafana
2. **Isolation réseau** : réseau dédié pour les métriques (pas sur le réseau IB)
3. **RBAC Grafana** : dashboards spécifiques par équipe/projet
4. **Audit** : logs d'accès aux données sensibles (consommation par utilisateur)

### 9.4 Organisation

1. **Dashboards hiérarchiques** : Overview → Rack → Node → GPU
2. **Alertes actionnables** : chaque alerte doit avoir une procédure associée
3. **Documentation** : maintenir un wiki avec les métriques et leur signification
4. **Revue périodique** : analyser les tendances mensuellement

---

## 10. Conclusion

L'observabilité d'un cluster HPC nécessite une approche spécifique qui combine :
- Une collecte multi-couches (hardware → application)
- Une infrastructure de stockage capable de gérer la cardinalité et la rétention longue
- Un alerting orienté prévention pour éviter les pertes de jobs
- Une intégration étroite avec l'ordonnanceur pour contextualiser les métriques

VictoriaMetrics, couplé aux exporters Prometheus spécialisés, offre une solution robuste et performante pour relever ces défis. L'investissement dans une observabilité complète se rentabilise rapidement : détection précoce des pannes, optimisation de l'utilisation des ressources, et réduction du temps perdu sur les jobs échoués.

---

## Annexe : Checklist de déploiement

- [ ] Exporters déployés sur tous les nœuds (node, dcgm, ipmi)
- [ ] vmagent configuré avec scrape adaptatif
- [ ] VictoriaMetrics cluster dimensionné et répliqué
- [ ] Loki déployé pour les logs de jobs
- [ ] Alertmanager configuré avec escalation
- [ ] Dashboards Grafana créés et testés
- [ ] Scripts prolog/epilog Slurm en place
- [ ] Documentation des runbooks d'alerte
- [ ] Backup et disaster recovery testés
- [ ] Formation équipe exploitation

---

*Article rédigé dans le cadre du programme Monitoring360 - Observabilité Industrielle*

*Pour plus d'informations sur les formations VictoriaMetrics et l'observabilité HPC, contactez Erythix / Aureonis.*

