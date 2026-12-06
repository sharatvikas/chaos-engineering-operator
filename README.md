# chaos-engineering-operator

> A **Kubernetes operator** for running controlled chaos experiments on your cluster — pod failures, network partitions, CPU/memory pressure, and DNS failures — with built-in safety gates, SLO monitoring, and automatic rollback.

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![Go 1.22+](https://img.shields.io/badge/go-1.22+-00ADD8.svg)](https://go.dev)
[![Kubernetes](https://img.shields.io/badge/kubernetes-1.28+-326CE5.svg)](https://kubernetes.io)
[![CRD](https://img.shields.io/badge/CRD-v1-blue.svg)](config/crd)

---

## Philosophy

Chaos engineering is not about breaking things randomly. It's about **validating hypotheses** about your system's resilience under known failure conditions, in a controlled, observable, and stoppable way.

This operator makes chaos experiments:
- **Declarative** — define experiments as Kubernetes CRs
- **Safe** — automatic abort if SLO burn rate exceeds threshold
- **Auditable** — every experiment is logged with full timeline
- **Gradual** — progressive blast radius (1 pod → 10% → 50%)

---

## How It Fits Together

```mermaid
flowchart LR
    U["kubectl apply / chaosctl"] --> CR["ChaosExperiment CR"]
    CR --> C["Controller<br/>phase state machine · cron scheduler · dry-run"]
    C --> S["safety<br/>preflight guards + Prometheus SLO gates"]
    S <--> P[("Prometheus")]
    C --> F["faults<br/>pod/container kill · CPU/memory stress ·<br/>netem delay · iptables partition · DNS"]
    F --> T["Target pods<br/>(label selector × percent × mode)"]
    C --> R["reporting"]
    R --> CM[("ConfigMap<br/>audit history")]
    R --> SL["Slack webhook"]
```

---

## Custom Resources

### ChaosExperiment

```yaml
apiVersion: chaos.sharatvikas.io/v1alpha1
kind: ChaosExperiment
metadata:
  name: kill-payment-pods
  namespace: production
spec:
  target:
    selector:
      matchLabels:
        app: payments-api
    namespace: production
    percentage: 30            # Affect 30% of matching pods
    mode: Random              # Random | All | Fixed
    minHealthyReplicas: 2     # Preflight guard: never leave < 2 running

  fault:
    type: PodKill             # See the Fault Catalog below for all types
    podKill:
      gracePeriodSeconds: 0   # Hard kill

  duration: 10m
  cooldown: 5m

  safetyGates:
    - type: SLOBurnRate
      service: payments-api
      threshold: "5x"         # Abort if burn rate > 5x normal
    - type: ErrorRate
      service: payments-api
      threshold: "10"         # Abort if error rate > 10%

  schedule:
    cron: "0 14 * * 2"        # Every Tuesday at 2pm
    timezone: "America/Denver"

  notifications:
    slack: "#chaos-experiments"
    pagerduty: false          # Don't page on-call during planned chaos
```

Runnable, fully-annotated manifests for every fault type live in
[`config/samples/`](config/samples). A step-by-step walkthrough is in
[`docs/WALKTHROUGH.md`](docs/WALKTHROUGH.md).

---

## Fault Catalog

Every fault implements a single `Injector` interface (`Inject` / `Rollback` /
`Describe`) and is wired into the controller through a registry, so the fault
set is fully data-driven.

| Fault | Params key | Injection mechanism | Rollback |
|-------|------------|---------------------|----------|
| `PodKill` | `podKill` | Deletes pods with a configurable grace period | None (workload controller reschedules) |
| `ContainerKill` | `containerKill` | Exec's `kill -<signal> 1` into a named container (SPDY stream to kubelet) | None (kubelet restarts container) |
| `NetworkDelay` | `networkDelay` | Privileged node sidecar applies `tc`/`netem` latency + jitter to the pod's egress | Deletes sidecar; `tc qdisc del` on preStop |
| `NetworkPartition` | `networkPartition` | Privileged node sidecar `iptables -j DROP` on FORWARD (egress/ingress, optional peer CIDRs) | Deletes sidecar; `iptables -D` on preStop |
| `CPUStress` | `cpuStress` | `stress-ng` pod co-scheduled on the target's node | Deletes stress pod |
| `MemoryStress` | `memoryStress` | `stress-ng --vm` pod co-scheduled on the target's node | Deletes stress pod |
| `DNSFailure` | — | Privileged node sidecar drops port-53 (UDP+TCP) from the pod IP | Deletes sidecar; `iptables -D` on preStop |

`DiskFill` and `NodeDrain` are reserved in the API enum but not yet
implemented; the registry returns a clear error if they are requested.

Every artifact the operator creates is labelled with
`chaos.sharatvikas.io/experiment=<name>`, so rollback deletes **only** the pods
that experiment created — concurrent experiments never disturb each other.

Artifact **names** are `<fault-prefix>-<truncated-target>-<hash>`, where the
hash is a deterministic digest of the experiment identity, the target pod, and
the fault family. Two experiments injecting the same fault into the same target
therefore get distinct names and never collide on create, while the name stays
stable across reconciles. Names are always valid DNS-1123 labels ≤ 63 chars.
Rollback selects purely by label, so it is unaffected by the naming scheme.

---

## Safety Architecture

Safety is layered: cheap static guards run first (they never call out to
Prometheus, so they never "fail open"), then live SLO gates gate both the
start and the entire duration of the experiment.

```mermaid
stateDiagram-v2
    [*] --> Pending
    Pending --> PreflightCheck
    state PreflightCheck {
        [*] --> StaticGuards
        StaticGuards: Static guards (no network calls)<br/>namespace denylist · min-healthy-replicas
        StaticGuards --> SLOGates: pass
        SLOGates: Prometheus SLO gates<br/>burn rate · error rate · availability · PromQL
    }
    PreflightCheck --> Aborted: guard or gate fails
    PreflightCheck --> Running: all pass
    Running: Running<br/>inject fault into selected pods<br/>(label selector × percent × mode)
    Running --> Running: re-poll SLO gates every requeue
    Running --> Aborted: SLO breached → halt + auto-rollback
    Running --> Cooldown: duration elapsed → rollback
    Cooldown --> Completed
    Aborted --> [*]
    Completed --> [*]
```

- **Fail-safe on selection errors:** if preflight target selection errors while
  a `minHealthyReplicas` guard is set, the experiment is **blocked**, not run.
- **Fail-open on Prometheus errors:** if a Prometheus query itself errors
  (endpoint down), the SLO gate logs and continues rather than blocking all
  chaos on a monitoring outage — a deliberate, documented trade-off.

---

## Quick Start

### Install with Helm

```bash
helm repo add chaos-operator https://sharatvikas.github.io/chaos-engineering-operator/charts
helm install chaos-operator chaos-operator/chaos-engineering-operator \
  --namespace chaos-system --create-namespace \
  --set prometheus.url=http://prometheus.monitoring:9090 \
  --set slack.webhookUrl=$SLACK_WEBHOOK
```

### Run Your First Experiment

```bash
# Install the CRD
kubectl apply -f config/crd/chaosexperiment.yaml

# Validate targeting + safety gates without injecting (set spec.dryRun: true),
# then apply a fully-annotated sample experiment
kubectl apply -f config/samples/pod-kill-experiment.yaml

# Watch it move through its phases
kubectl get chaos recommendation-service-pod-kill -n staging -w

# Inspect the outcome (phase, targeted pods, abort reason, conditions)
kubectl describe chaos recommendation-service-pod-kill -n staging
```

Samples are provided for every fault type:

```bash
ls config/samples/
# container-kill-experiment.yaml   memory-stress-scheduled.yaml
# cpu-stress-experiment.yaml       network-partition-experiment.yaml
# delay-experiment.yaml            pod-kill-experiment.yaml
```

---

## Try it locally

The `demo/` directory runs the operator end-to-end on a real Kubernetes cluster (e.g. [`kind`](https://kind.sigs.k8s.io/)): it deploys the controller, kills real pods of a target Deployment, watches the workload self-heal, and shows the two-layer safety system **refusing** unsafe experiments (min-healthy-replicas and namespace-denylist guards → `Aborted`).

```bash
# Requires a Kubernetes cluster (e.g. kind). Full step-by-step in demo/README.md.
kind create cluster --name sre-platform
docker build -t chaos-operator:demo . && kind load docker-image chaos-operator:demo --name sre-platform
kubectl create namespace chaos-demo
kubectl apply -f config/crd/chaosexperiment.yaml
helm install chaos-operator ./helm/chaos-operator -n chaos-demo \
  --set image.repository=chaos-operator --set image.tag=demo --set crds.install=false
kubectl apply -f demo/target-deployment.yaml
kubectl apply -f demo/podkill-experiment.yaml   # happy path -> Completed
kubectl apply -f demo/guard-minhealthy.yaml     # blocked  -> Aborted
kubectl apply -f demo/guard-denylist.yaml       # blocked  -> Aborted
```

This proves the phase state machine, real fault injection + self-healing, and both preflight safety guards. See [`demo/OUTPUT.md`](demo/OUTPUT.md) for the captured real run and [`demo/README.md`](demo/README.md) for the complete walkthrough.

---

## Project Structure

```
chaos-engineering-operator/
├── api/
│   └── v1alpha1/
│       ├── chaosexperiment_types.go   # CRD types + fault params
│       └── zz_generated_deepcopy.go
├── cmd/
│   ├── operator/main.go               # controller-manager entrypoint
│   └── chaosctl/main.go               # CLI
├── internal/
│   ├── controller/
│   │   ├── chaosexperiment_controller.go  # phase state machine
│   │   ├── dryrun.go                       # dry-run simulation
│   │   └── scheduler.go                    # cron scheduling
│   ├── faults/
│   │   ├── injector.go        # Injector interface + Registry + rollback
│   │   ├── executor.go        # target selection + dispatch
│   │   ├── pod_kill.go        # PodKillInjector
│   │   ├── container_kill.go  # ContainerKillInjector (exec)
│   │   ├── network.go         # NetworkDelay + NetworkPartition injectors
│   │   ├── stress.go          # CPU + Memory stress injectors
│   │   └── dns.go             # DNSInjector
│   ├── safety/
│   │   ├── gates.go           # Prometheus SLO gates
│   │   └── preflight.go       # namespace denylist + min-healthy guards
│   └── reporting/report.go    # structured reports (ConfigMap + Slack)
├── config/
│   ├── crd/                   # CRD manifest
│   └── samples/               # one runnable ChaosExperiment per fault type
├── helm/                      # Helm chart
└── docs/WALKTHROUGH.md        # end-to-end example walkthrough
```

---

## Comparison with Chaos Mesh / Litmus

| Feature | chaos-engineering-operator | Chaos Mesh | Litmus |
|---------|---------------------------|------------|--------|
| SLO-aware safety gates | ✅ Native | ❌ | Partial |
| Progressive blast radius | ✅ | ❌ | ❌ |
| No daemon required | ✅ | ❌ (daemonset) | ❌ |
| Terraform-native schedule | ✅ | ❌ | ❌ |
| GameDay suite orchestration | ✅ | ❌ | ✅ |
| Lightweight (<50MB image) | ✅ | ❌ | ❌ |

---

## Roadmap

- [x] PodKill, ContainerKill, CPUStress, MemoryStress
- [x] NetworkDelay (tc/netem) + NetworkPartition (iptables) + DNSFailure
- [x] SLO burn rate / error rate / availability safety gates
- [x] Static preflight guards (namespace denylist, min-healthy-replicas)
- [x] Halt + auto-rollback on mid-experiment SLO breach
- [x] Dry-run simulation + cron scheduling
- [ ] DiskFill and NodeDrain faults
- [ ] ChaosSuite controller (GameDay orchestration)
- [ ] Web UI dashboard
- [ ] GameDay report PDF export

---

## License

MIT — see [LICENSE](LICENSE).
