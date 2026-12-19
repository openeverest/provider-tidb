# TiDB Provider

> [!WARNING]
> **Pre-alpha.** OpenEverest v2 and this provider are under active development. CRD schemas,
> chart values and defaults change frequently, including in breaking ways, and there is no
> supported upgrade path between versions yet. Not for production use.

[![Status](https://img.shields.io/badge/status-pre--alpha-orange)](https://github.com/openeverest/openeverest)
[![CI](https://github.com/openeverest/provider-tidb/actions/workflows/ci.yaml/badge.svg?branch=main)](https://github.com/openeverest/provider-tidb/actions/workflows/ci.yaml)
[![Release](https://img.shields.io/github/v/release/openeverest/provider-tidb)](https://github.com/openeverest/provider-tidb/releases)
[![Go Reference](https://pkg.go.dev/badge/github.com/openeverest/provider-tidb.svg)](https://pkg.go.dev/github.com/openeverest/provider-tidb)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue)](LICENSE)

Run [**TiDB**](https://github.com/pingcap/tidb) — a distributed, MySQL-compatible SQL database —
on Kubernetes through [OpenEverest](https://github.com/openeverest/openeverest), backed by
[**TiDB Operator v2**](https://github.com/pingcap/tidb-operator).

## What this is

OpenEverest providers translate a single, technology-agnostic `Instance` custom resource into
the native custom resources of an upstream Kubernetes operator. This repository is the provider
for TiDB: it owns the technology-specific knowledge — components, topologies, versions and
parameters — so that users, the API server, and the UI stay technology-agnostic.

A TiDB cluster is composed of three mandatory components plus optional TiFlash and TiProxy, each
reconciled into its own TiDB Operator v2 resource:

| Component | Role | Operator resource |
|---|---|---|
| `pd` | Placement Driver — metadata, timestamps (TSO), scheduling | `PDGroup` |
| `tikv` | Distributed key-value storage engine | `TiKVGroup` |
| `tidb` | Stateless SQL layer (MySQL protocol) | `TiDBGroup` |
| `tiflash` *(optional)* | Columnar replicas for analytical queries (HTAP) | `TiFlashGroup` |
| `tiproxy` *(optional)* | Connection proxy in front of TiDB: balances sessions and keeps them open while TiDB changes | `TiProxyGroup` |

> [!IMPORTANT]
> **This provider is not standalone.** It requires an OpenEverest installation (core CRDs and
> controller) in the cluster. Installing this chart on its own does nothing.
> See [Install OpenEverest](https://openeverest.io/documentation/current/quick-install.html).

```mermaid
flowchart LR
    U([User / API / UI]) -->|creates| I["Instance<br/>core.openeverest.io"]
    I --> P["provider-tidb<br/>(this repository)"]
    P -->|reconciles into| O["Cluster + PDGroup +<br/>TiKVGroup + TiDBGroup<br/>core.pingcap.com"]
    O --> W["TiDB Operator v2"]
    W --> R[("Pods, Services,<br/>Secrets, PVCs")]
    P -->|status, endpoint,<br/>credentials| I
```

The provider watches `Instance` resources whose `spec.providerRef.name` is `tidb`, generates a
shared `Cluster` plus one component group per component, and reports cluster health and the MySQL
connection endpoint back onto `Instance.status`. It never manages pods directly — all lifecycle
work is delegated to the operator.

## Compatibility

| provider-tidb | OpenEverest | TiDB Operator | Kubernetes |
|---|---|---|---|
| `0.4.x` | `2.0.0-alpha.2` | `v2.0.1` | `1.32` – `1.36` |
| `0.3.x` | `2.0.0-alpha.1` | `v2.0.1` | `1.32` – `1.36` |
| `0.2.x` | `2.0.0-dev.4` and earlier previews | `v2.0.1` | `1.30` – `1.36` |
| `0.1.x` | `2.0.0-dev.4` and earlier previews | `v2.0.1` | `1.30` – `1.36` |

SemVer ranks `2.0.0-dev.*` above `2.0.0-alpha.1`, so the rows name exact OpenEverest versions
rather than ranges.

Each chart also names the OpenEverest it is built for, in the `openeverest.io/contract-version`
annotation of its `Chart.yaml`, which `make generate` writes. A Helm install on an OpenEverest
that does not serve that version fails, and a build applied any other way waits, unready, until
OpenEverest serves it; see [Installation](#installation).

Optional integrations, needed only for the features that use them:

| Feature | Requires | Tested with |
|---|---|---|
| [Monitoring](#monitoring) | A monitoring extension, e.g. [monitoring-victoriametrics](https://github.com/openeverest/monitoring-victoriametrics) or [monitoring-prometheus](https://github.com/openeverest/monitoring-prometheus) | monitoring-victoriametrics |
| [Certificates from cert-manager](#certificates-from-cert-manager) | cert-manager | `v1.20.2` |
| [Backups and restores](#backup-storages) | S3-compatible object storage, as an `s3` `BackupStorage` | AWS S3 API, SeaweedFS, Linode Object Storage |

The bundled operator manages TiDB engine versions independently (see [Versions](#versions)).

## Capabilities

What you can do to a running instance through the `Instance` API. Upgrading the provider itself
is covered under [Installation](#installation).

| Capability | Status | Notes |
|---|---|---|
| Provisioning | ✅ | PD + TiKV + TiDB, optionally TiFlash and TiProxy |
| Horizontal scaling | ✅ | Per-component `replicas`; TiKV can't be scaled in below PD's `max-replicas` (see below) |
| Vertical scaling (CPU / memory) | ✅ | Per-component `resources` |
| Custom configuration | ✅ | Inline TOML `config` per component |
| Scheduling policy | ✅ | Per-component `schedulingPolicy` (node selector, affinity, tolerations, topology spread, scheduler) |
| Pod disruption budgets | ✅ | Multi-replica components allow one voluntary pod eviction at a time; single-replica components remain drainable |
| Version upgrades | ✅ | Change the version bundle; the operator rolls PD → TiFlash → TiKV → TiDB. TiProxy has its own version line. Downgrades are rejected |
| Monitoring | ✅ | Metrics of PD, TiKV, TiDB, TiFlash and TiProxy sent to the `MonitoringDestination`s in `spec.monitoring.destinations` (see [Monitoring](#monitoring)) |
| TLS | ✅ | mTLS between components and TLS for MySQL clients (preferred or required), with certificates from cert-manager, your own CA or the provider (see [Security](#security)) |
| Root password | ✅ | Generated, or your own from the Secret in `spec.userSecretRef`, applied when the cluster is created (see [Your own root password](#your-own-root-password)) |
| Connection proxy | ✅ | Optional TiProxy: session balancing and connections that survive TiDB restarts and scaling (see [TiProxy](#tiproxy)) |
| External access | ✅ | `service.serviceType` `LoadBalancer` or `NodePort` on `tidb` or `tiproxy` (see [External access](#external-access)) |

Stateful components (PD, TiKV, TiFlash) additionally report:

| Capability | Status | Notes |
|---|---|---|
| Persistent storage | ✅ | Per-component size and storage class |
| Storage expansion | ✅ | Grow `storage.size`; shrinking is rejected. Needs an expandable StorageClass (see below) |
| Backups (on demand) | ✅ | Full snapshot to S3-compatible storage (BR) |
| Backups (scheduled) | ✅ | Cron schedules per storage with count or time retention (see below) |
| Point-in-time recovery | ✅ | Continuous log backup to one storage; restore a point of it into a new Instance (see [Point-in-time recovery](#point-in-time-recovery)) |
| Restore | ✅ | Into an existing Instance, or seed a new one via `spec.dataSource` |
| Backup deletion | ✅ | Deleting a `Backup` removes its data from the storage, or keeps it with `deletionPolicy: Retain` (see below) |

See [ROADMAP.md](ROADMAP.md) for the planned work.

> [!IMPORTANT]
> Growing `spec.components.{pd,tikv,tiflash}.storage.size` resizes the existing PVCs in place, which only
> works if their StorageClass sets `allowVolumeExpansion: true`
> (`kubectl get storageclass <name> -o jsonpath='{.allowVolumeExpansion}'`). On a StorageClass
> without it — e.g. the k3s/kind `local-path` default — the TiDB Operator leaves the volumes at their
> old size. Volumes can never be shrunk; the provider holds back a smaller size (see
> [Validation](#validation)).

> [!IMPORTANT]
> Scaling **TiKV** in takes the removed nodes offline first: the operator evicts their
> leaders and PD moves their regions to the remaining nodes before the pods are deleted. PD keeps
> `max-replicas` copies of every region (3 by default) and refuses to remove a node once fewer than
> that would remain, so the provider holds back such a scale-in instead of leaving it stuck. The limit is
> read from `[replication] max-replicas` in the PD `config` (as the `tidb-dev` preset sets it); PD
> only applies that setting when the cluster is created. Creating or scaling out a smaller cluster
> is still allowed.

> [!IMPORTANT]
> **TiFlash** runs while `spec.components.tiflash` is present with a replica count other than `0`
> (the UI defaults to `0`). Tables are only copied to TiFlash once you ask for it, e.g.
> `ALTER TABLE t SET TIFLASH REPLICA 1`. Setting the replica count to `0` (or removing the
> component) deletes the TiFlash nodes after the operator takes their stores offline. A store
> can't go offline while tables still need more TiFlash replicas than the nodes left, so run
> `ALTER TABLE ... SET TIFLASH REPLICA 0` on those tables before scaling TiFlash in or turning it off.
> PD also refuses to remove a store if fewer stores than its `max-replicas` (3 by default) would be
> left, so a cluster with fewer TiKV nodes than that can't turn TiFlash off.
> The Instance's `Ready` condition is `False` with `tiflash (removing)` until the nodes are gone.
>
> Once a table has TiFlash replicas, the optimizer may read it from TiFlash in *any* session,
> including parts of OLTP transactions. If TiFlash is busy with analytical queries, those
> transactions slow down. Pin OLTP connections to the row store with
> `SET SESSION tidb_isolation_read_engines = 'tikv,tidb'` (or the equivalent connection parameter)
> and let analytical sessions use `'tiflash,tidb'`. To make TiKV the default for every session
> instead, set it in the TiDB `config` (TiDB pods restart one at a time to apply it); sessions can
> still opt in to TiFlash with `SET SESSION tidb_isolation_read_engines = 'tiflash,tidb'`:
>
> ```toml
> [isolation-read]
> engines = ["tikv", "tidb"]
> ```
>
> TiFlash runs analytical joins and aggregations in memory: give it at least 32Gi, which is what
> the `tidb-analytics` preset uses.

> [!NOTE]
> TiDB Operator v2 has no controller for `BackupSchedule`, so the provider runs
> `spec.backup.storages[].schedules` itself: each cron slot creates a `Backup` (with
> `spec.scheduleName`) that runs like an on-demand one. A slot fires only while the Instance is
> `Available` and no earlier run of the same schedule is in progress, and is skipped if
> it can't start within 10 minutes. Retention is anchored on successful backups: `count: N` keeps
> the N newest successful backups, and `time` keeps everything inside the window plus the newest
> successful backup. Pruned backups follow their own `deletionPolicy`. An invalid cron expression
> sets the `BackupConfigured` condition to `False` with reason `BackupScheduleInvalid`.

> [!NOTE]
> Deleting a `Backup` follows its `deletionPolicy` at the time of deletion, so it can be switched
> on a live `Backup`. With `Delete` (the default) TiDB Operator runs a clean job that removes the
> backup's folder from the storage, and the `Backup` stays `Deleting` until it has. With `Retain`
> the data stays where it is. Delete the backups you no longer need before their `Instance`: a
> `Backup` whose `Instance` is gone can't be deleted yet
> ([openeverest/openeverest#3373](https://github.com/openeverest/openeverest/issues/3373)).

## Installation

The provider chart is published as an OCI artifact:

```bash
helm install provider-tidb \
  oci://ghcr.io/openeverest/charts/provider-tidb \
  --version <chart-version> \
  --namespace everest-system
```

The chart is self-contained:

- **TiDB Operator v2 is bundled** as a chart dependency and installed automatically. Disable it
  with `--set operator.enabled=false` to run against an externally managed operator.
- **The TiDB CRDs are installed by a pre-install hook.** They are ~15 MB — too large to ship
  inside the Helm release — so a `Job` applies the pinned CRD manifest from the operator's GitHub
  release before the operator and provider start. This requires cluster egress to that URL; point
  `--set crds.url=...` at a mirror for air-gapped clusters, or `--set crds.install=false` to manage
  the CRDs yourself.
- **It registers an admission webhook**, so an invalid `Instance` is rejected when it is written,
  by `kubectl`, GitOps or the API, with every error and its field path; see
  [Validation](#validation). The chart generates the webhook's serving certificate and keeps it
  across upgrades; set `admission.certManager.enabled=true` to have cert-manager issue it, or
  supply one through `admission.certs`.
- **Its pods meet the restricted Pod Security Standard and OpenShift's `restricted-v2` SCC**: no
  fixed UIDs or GIDs, and seccomp `RuntimeDefault`. The CRD hook's `kubectl` image runs as root,
  so outside OpenShift the hook runs as UID 65534; on OpenShift the SCC picks the UID. The chart
  detects OpenShift from the `security.openshift.io/v1` API, so pass
  `--api-versions security.openshift.io/v1/SecurityContextConstraints` to `helm template`.
  On OpenShift the provider also moves TiDB's slow log to an `emptyDir` with TiDB Operator's
  `slowLog` sidecar, because TiDB can't write it to `/` as a non-root UID; TiDB then rejects
  `log.slow-query-file` in the component `config`.

With Helm or Flux, the install fails, before anything is applied, when the OpenEverest in the
cluster does not serve the OpenEverest the chart is built for, and the error names the
OpenEverest it needs. Argo CD, and any tool that applies pre-rendered manifests, renders the
chart without reading the cluster, so that check passes there. Whichever tool applies it, a new
build of the provider that the installed OpenEverest does not support stays running but unready
until OpenEverest does, with a Warning Event on the `Provider` that says why (see
[Troubleshooting](#troubleshooting)). Under the chart's default `RollingUpdate` strategy, the
previous build, if any, keeps serving meanwhile.

To install anyway, set `compatibility.acknowledge.coreVersion` to the OpenEverest version the
cluster runs, which the error also names. The chart writes it on the `Provider`, its
`BackupClass` and the presets as `openeverest.io/compatibility-acknowledged`, and the provider
reads it on its `Provider` at startup, so it lets a held build start too. It holds on that
release and on later ones that keep its contract, such as its patch releases, and expires with
the first OpenEverest release that changes the contract, which is checked again.

The chart sets no annotation for any tool itself: `openeverest.annotations` adds annotations to
the `Provider`, its `BackupClass` and the presets, such as `argocd.argoproj.io/sync-wave: "-1"`
to have Argo CD apply them before the provider's `Deployment` and the bundled operator.

Upgrade and uninstall:

```bash
helm upgrade provider-tidb oci://ghcr.io/openeverest/charts/provider-tidb \
  --version <chart-version> --namespace everest-system
helm uninstall provider-tidb --namespace everest-system
```

Uninstalling the chart does **not** delete running `Instance` resources, the TiDB CRDs, or any
data.

### Upgrading from 0.3.x

- **Breaking:** TLS moved from `spec.topology.parameters.tls` (`cluster`, `client`,
  `certManager`) to `spec.parameters.tls` (`mode`, `issuer`, `additionalNames`). Instances that
  still carry the old fields fail validation, and the provider leaves their TiDB resources alone,
  until you move them; see [Migrating](#migrating-from-spectopologyparameterstls).
- With cert-manager installed, new Instances get their certificates from it instead of from the
  provider. Existing Instances keep their source.

### Upgrading from 0.2.x

0.3.x is built for OpenEverest `2.0.0-alpha.1`, which has no conversion from the developer
previews: install both on a fresh cluster. The changes, for reference:

- **Breaking:** the **Monitoring** toggles (`spec.topology.parameters.monitoring`) and the
  chart's `podMonitor.labels` and `vmPodScrape.labels` are gone, and the provider no longer
  creates `PodMonitor`s or `VMPodScrape`s. List a `MonitoringDestination` in
  `spec.monitoring.destinations` instead (see [Monitoring](#monitoring)). The scrape objects an
  Instance already has (`<instance>-metrics`, `<instance>-vm-metrics`) are left in place until
  the Instance is deleted; delete them by hand once a destination scrapes the Instance, or the
  Instance is scraped twice.
- The chart grants the provider read access to the monitoring classes, destinations and
  bindings and to namespaces, and drops its `PodMonitor` and `VMPodScrape` permissions.
- **Breaking:** `BackupStorage`s use core's backup storage classes (`backupStorageClassRef`,
  `location`, `parameters`, `authentication`, `tls`; see [Backup storages](#backup-storages)).
  New backups and the point-in-time recovery log move to a path per Instance. A backup taken
  before the upgrade keeps the folder its BR backup wrote to, and restores read it from there;
  the log backup starts a new stream, so take a full backup after the upgrade.
- The `br` BackupClass names the provider in `providerManaged.providerRef` and declares the `s3`
  storage class it writes to. The provider claims it, so the chart grants it `patch` on
  `backupclasses/status` and read access to `backupstorageclasses`.

### Upgrading from 0.1.x

- Existing Instances are left as they are: the provider does not restart their pods or change
  their TiDB resources, and they stay plaintext. TLS ([Security](#security)) can only be chosen
  when an Instance is created; new Instances get it by default in the UI.
- The chart grants the provider new permissions: ServiceAccounts, Roles and RoleBindings (for the
  account BR jobs run as) and cert-manager `Issuer`s and `Certificate`s.
  `helm upgrade --reuse-values` works.
- BR backup and restore jobs could not start in 0.1.x
  ([#63](https://github.com/openeverest/provider-tidb/issues/63)). A `Backup` or `Restore` still
  `Running` from before the upgrade keeps waiting for a job that cannot start; delete it and
  create it again.

### Air-gapped installs

Set `--set crds.install=false` to skip the CRD network pull entirely, then install the CRDs
yourself first (server-side apply is required — the schemas exceed the client-side limit):

```bash
# From your own mirror of the pinned manifest:
kubectl apply --server-side -f tidb-operator.crds.yaml

helm install provider-tidb oci://ghcr.io/openeverest/charts/provider-tidb \
  --version <chart-version> --namespace everest-system \
  --set crds.install=false
```

Alternatively keep the hook and only repoint it at an internal mirror with
`--set crds.url=https://mirror.internal/tidb-operator.crds.yaml`.

## Usage

Verify that the provider registered itself:

```bash
kubectl get providers.core.openeverest.io tidb
```

Create an instance:

```yaml
apiVersion: core.openeverest.io/v1alpha1
kind: Instance
metadata:
  name: my-tidb
spec:
  providerRef:
    name: tidb
  version: "8.5.8"
  topology:
    type: cluster
  components:
    pd:
      type: pd
      replicas: 3
      storage:
        size: 20Gi
    tikv:
      type: tikv
      replicas: 3
      storage:
        size: 50Gi
    tidb:
      type: tidb
      replicas: 2
```

`spec.version` and `spec.topology` are optional; the provider defaults apply (PD 3, TiKV 3,
TiDB 2, default version bundle). More examples live in [examples/](examples/).

Watch it come up and read the connection details:

```bash
kubectl get instances.core.openeverest.io my-tidb -w
kubectl get instances.core.openeverest.io my-tidb -o jsonpath='{.status.connectionSecretRef.name}'
```

The connection secret holds the MySQL `host`, `port` (4000, or 6000 through [TiProxy](#tiproxy)),
`username` (`root`) and `password`, and the same endpoint as a `uri`
(`mysql://root:<password>@<host>:<port>/?tls=false`, with `tls=true` under [TLS](#security)).
The provider generates a random `root` password on first bootstrap (via the operator's
`bootstrapSQL`), stores it in a Secret, and surfaces it here. Connect with any MySQL client:

```bash
mysql -h my-tidb-tidb.<namespace> -P 4000 -u root -p"$(kubectl get secret my-tidb-conn -o jsonpath='{.data.password}' | base64 -d)"
```

#### Your own root password

To choose the root password instead, put it under the `password` key of a Secret in the Instance's
namespace and name that Secret in `spec.userSecretRef`:

```yaml
apiVersion: v1
kind: Secret
metadata: {name: my-tidb-root-password}
stringData:
  password: <your password>
---
apiVersion: core.openeverest.io/v1alpha1
kind: Instance
metadata: {name: my-tidb}
spec:
  providerRef: {name: tidb}
  userSecretRef: {name: my-tidb-root-password}
  # ...
```

The password is applied **only when the cluster is created**: TiDB runs the `bootstrapSQL` once,
on first bootstrap, and the operator doesn't let it change afterwards. So:

- `spec.userSecretRef` can only be set on a new Instance, and can't be changed or removed later.
- The provider copies the password into `<instance>-tidb-root` (and the connection Secret) and never
  reads your Secret again: editing or deleting it later changes nothing. Change the password with
  `ALTER USER` and update `<instance>-tidb-root` instead.
- It can't be combined with `spec.dataSource`: the restored data carries the root password of the
  cluster it was backed up from (see below).
- The password must not be empty or contain control characters (such as newlines). Until the Secret
  exists and holds a valid password the provider waits, reporting it in the `Ready` condition.

The UI offers the same as **Root password** under *Database Version*: it creates the Secret
(labelled `openeverest.io/definition: root`) or lets you pick an existing one.

A BR restore brings back the backed-up cluster's users and grants (`mysql.user` and the other
privilege tables), root's password included. So the connection Secret keeps working, each backup
records the root password of the Instance it was taken from, and after a restore the restored
Instance's connection Secret switches to that password. A clone made from another Instance's backup
therefore has the source's root password; change it with `ALTER USER` and update
`<instance>-tidb-root` if they should differ. For backups taken by an earlier provider version the
source Instance's current root password is used, and if that Instance is gone the Restore's message
says the password is unknown.

### External access

By default TiDB (and TiProxy) are reachable only inside the cluster. To connect from outside, set
`service` on the component clients connect to: `tiproxy` while [TiProxy](#tiproxy) runs, `tidb`
otherwise.

```yaml
spec:
  components:
    tidb:
      service:
        serviceType: LoadBalancer      # or NodePort; ClusterIP (default) is in-cluster only
        annotations:                   # optional, copied onto the Service (e.g. cloud LB settings)
          service.beta.kubernetes.io/aws-load-balancer-internal: "true"
        loadBalancerService:
          sourceRanges: [203.0.113.0/24]   # optional client CIDRs allowed through the LoadBalancer
```

TiDB Operator v2 keeps its own `<instance>-tidb` and `<instance>-tiproxy` Services ClusterIP, so the
provider adds `<instance>-tidb-external` (or `<instance>-tiproxy-external`) in front of the same
pods, exposing only the MySQL port (4000, or 6000 for TiProxy). Setting `serviceType` back to
`ClusterIP`, or turning TiProxy off, removes it.

The connection Secret then reports:

- **LoadBalancer:** `host` is the address the cloud assigned (hostname, else IP) once it is
  assigned; until then it stays in-cluster.
- **NodePort:** `host` stays in-cluster, since every node serves the port; `node_port` holds the port
  to use with any node's address.

Either way `internal_host` and `internal_port` keep the in-cluster endpoint. Exposing `tidb` while
TiProxy runs is allowed, with a warning: the connection Secret keeps pointing at TiProxy, and
external clients bypass it.

With [TLS](#security), the certificates name only the in-cluster Services, so clients that verify
the hostname reject the external address. Add the DNS name they use (the LoadBalancer hostname, or
your own record pointing at it) to `spec.parameters.tls.additionalNames`; IP addresses can't be
added. On a running Instance that reissues the certificates and restarts TiDB once you approve the
maintenance.

### Backup storages

The `br` BackupClass writes to `BackupStorage`s of the built-in `s3` class, with `AccessKey`
authentication. Create the credentials Secret first, then the storage:

```yaml
apiVersion: v1
kind: Secret
metadata: {name: my-s3-credentials}
stringData:
  AWS_ACCESS_KEY_ID: <key id>
  AWS_SECRET_ACCESS_KEY: <secret>
---
apiVersion: backup.openeverest.io/v1alpha1
kind: BackupStorage
metadata: {name: my-s3}
spec:
  backupStorageClassRef: {name: s3}
  location: {objectStore: {bucket: my-backups, prefix: team-a}}
  parameters:
    region: us-east-1
    endpointURL: https://s3.us-east-1.amazonaws.com
    implementation: aws       # minio, ceph or other for S3-compatible stores
  authentication:
    mode: AccessKey
    credentialsSecretRef: {name: my-s3-credentials}
```

- Each Instance writes under its own path in the bucket,
  `<prefix>/backups/<namespace>/<instance>/<uid>/<storage>`: a folder per full backup, named after
  the `Backup`, and `_log` for the [point-in-time recovery](#point-in-time-recovery) log. Every
  `Backup` records the path in `status.path`, so a restore finds it after the source Instance is
  gone.
- BR is told the store is Amazon S3 only for `implementation: aws` (or unset) at an
  `amazonaws.com` endpoint; anything else is an S3-compatible store, whose region BR doesn't check.
- Not supported, and reported as incompatible by core: `implementation: gcs` (BR can't reach GCS
  through its S3 client), and `spec.tls` (a BR job trusts the system CA store only, and can't skip
  verification). Serve the store with a publicly trusted certificate, or over `http://`.

### Point-in-time recovery

Enable it on one storage of the Instance (TiDB runs one log backup per cluster):

```yaml
spec:
  backup:
    enabled: true
    classRef: {name: br}
    storages:
      - storageRef: {name: my-s3}
        pitr: {enabled: true}
```

Once the cluster is ready the provider starts a BR log backup (`backupMode: log`), the
`backups.br.pingcap.com` resource `<instance>-pitr`, that keeps running and writes TiKV's change
log to `_log` under the Instance's path in the storage (see [Backup storages](#backup-storages)). A point-in-time restore starts from a full
backup taken *after* the log backup started, so take one (on demand or from a schedule) to the same
storage. `status.backup.storages[].pitr` on the Instance then reports the restorable window and the
health of the log backup:

| `state` / `reason` | Meaning |
|---|---|
| `Available` / `WindowAvailable` | Every point from `earliestRestorableTime` (the oldest full backup the log covers) to `latestRestorableTime` (the log backup's checkpoint) is restorable |
| `Available` / `LogBackupLagging` | As above, but the checkpoint is over 15 minutes old: the log backup is stuck. Check the TiKV logs and `br log status` |
| `Unavailable` / `LogBackupStarting` | The log backup is waiting for the cluster, starting, or moving to another storage |
| `Unavailable` / `NoBaseBackup` | No full backup to that storage since the log backup started yet |
| `Unavailable` / `LogBackupFailed` | The log backup failed to start; the message carries BR's reason |

Restore a point into a **new** Instance by seeding it from the stream; `latest` restores up to the
checkpoint:

```yaml
spec:
  dataSource:
    type: PointInTime
    pointInTime:
      source:
        instanceRef: {name: my-tidb}
        storageRef: {name: my-s3}
      recoveryTarget: date        # or latest
      date: "2026-11-04T10:15:00Z"
  backup:
    enabled: true
    classRef: {name: br}
    storages:
      - storageRef: {name: my-s3}
```

The provider restores the newest full backup at or before that point and replays the log up to
it. A date before the window fails the restore; one past the checkpoint waits until the log backup
reaches it. The clone gets the root password recorded with that full backup.

> [!IMPORTANT]
> BR restores a point in time only into an empty cluster that runs no log backup, so an Instance
> can't be rolled back in place: a `Restore` of type `PointInTime` into the Instance that writes the
> stream fails and says so. BR before TiDB v8.5.5 also refuses *any* restore into a cluster whose log
> backup runs, so a `Restore` into an Instance with point-in-time recovery on fails and asks to turn
> it off first. A clone that enables point-in-time recovery itself starts its own log backup only
> after it has been seeded.
>
> Turning point-in-time recovery off, or moving it to another storage, stops the log backup and
> deletes its log data, which nothing can restore from once the stream is off. Full backups are
> kept. The log is not truncated while it runs, so it grows until point-in-time recovery is turned
> off.

> [!NOTE]
> Each component group expands into one instance resource per replica — e.g. `spec.components.tidb.replicas: 2`
> yields two `TiDB` resources (`kubectl get tidb`) and two pods, all belonging to one `TiDBGroup`
> (`kubectl get tidbgroup`). This mirrors how a Deployment owns its Pods.

### Status

The provider reports facts about the TiDB cluster; OpenEverest derives the Instance's phase
(`Pending`, `Provisioned`, `Terminating`) and conditions from them:

- **`Ready`** once every component group runs the replicas and version asked for. Until then its
  message lists what is waited for, e.g. `tikv (2/3 ready: <operator reason>)`.
- **`Available`** while clients can connect: the SQL tier they connect to (TiProxy when it's on,
  otherwise TiDB) has a ready pod, PD has a quorum of its members and at most one TiKV node that
  holds data is down, so it stays `True` through a rolling restart and while new nodes join. With more TiKV nodes down it is `Unknown`: whether every Region
  keeps a majority of its replicas depends on where PD placed them. The connection Secret is
  published as soon as the Instance is available.
- **Problems**: a pod stuck in `CrashLoopBackOff` (at kubelet's longest back-off),
  `ImagePullBackOff`, `ErrImageNeverPull`, `InvalidImageName` or `CreateContainerConfigError`,
  named by that reason.
- **Operations**: `Restoring` while a new Instance is seeded from `spec.dataSource`, `Upgrading`
  while a group rolls out a new version.
- **Desired replicas** per component, so clients show e.g. `2/3` while one pod restarts.

### Presets

The chart ships cluster-scoped `ClusterInstancePreset`s, so the UI can create a working cluster in
one click in any namespace:

| Preset | PD | TiKV | TiDB | TiFlash | TiProxy | Use it for |
|---|---|---|---|---|---|---|
| `tidb-dev` | 1 | 1 | 1 | — | — | A laptop or CI: the smallest cluster that runs (about 6 GiB) |
| `tidb-standard` | 3 | 3 | 2 | — | 2 | A highly available transactional database |
| `tidb-analytics` | 3 | 3 | 2 | 2 | 2 | Transactions plus analytics on the same data |

The `standard` and `analytics` presets spread stateful replicas across nodes and prefer separate
zones. New Instances enable PD's `region`, `zone` and `host` location labels; TiDB Operator copies
the corresponding node labels onto TiKV stores, so PD can place Region replicas across failure
domains. Existing Instances keep their prior PD configuration. Hand-written Instances can choose
the same placement through `spec.components.<name>.schedulingPolicy`, and can override PD's
`location-labels` config.

When a component has more than one replica, the provider creates a `PodDisruptionBudget` allowing
one voluntary eviction at a time. Removing the component or scaling it to one replica removes the
budget so node drains can still progress.

`tidb-dev` has no redundancy and sets PD's `max-replicas` to `1`, so PD stops trying to place
three copies of the data on its single TiKV node. To try TiFlash on it, add a `tiflash`
component with at least 4 GiB of memory; TiFlash is killed for running out of memory at 3 GiB.
Presets pin the default version bundle; a unit test fails if they fall behind it. They reference
no namespaced objects, such as Secrets or backup storages. Sizes and the list itself live under
`presets:` in [values.yaml](charts/provider-tidb/values.yaml); set `enabled: false` to hide one.

### TiProxy

[TiProxy](https://docs.pingcap.com/tidb/stable/tiproxy-overview) is a MySQL-protocol proxy in
front of TiDB. Clients connect to TiProxy, which:

- balances sessions across the TiDB nodes, and keeps rebalancing them: after a scale-out it
  migrates existing sessions to the new TiDB nodes, not just new connections;
- keeps client connections open while TiDB nodes are restarted (rolling upgrades, configuration
  changes) or removed by a scale-in, by migrating each session to another TiDB node first.

It runs while `spec.components.tiproxy` is present with a replica count other than `0` (the UI's
**Connection proxy (TiProxy)** section defaults to `0`; the `tidb-standard` and `tidb-analytics`
presets run two TiProxy nodes):

```yaml
spec:
  components:
    tiproxy:
      type: tiproxy
      replicas: 2
      resources:
        limits: {cpu: "2", memory: 2Gi}
```

Setting the replica count to `0` (or removing the component) deletes the TiProxy nodes; the
Instance's `Ready` condition is `False` with `tiproxy (removing)` until they are gone.

> [!IMPORTANT]
> **Turning TiProxy on or off changes the connection endpoint.** While TiProxy runs, the
> connection Secret points at TiProxy's Service `<instance>-tiproxy.<namespace>`, port `6000`;
> without it, at TiDB's `<instance>-tidb.<namespace>`, port `4000`. The Secret switches once the
> Instance is `Ready` again. Both Services keep working while both exist, so move clients over
> before turning TiProxy off: their connections through TiProxy are closed with it.

TiProxy has its own version line, independent of TiDB: every version bundle runs TiProxy
`v1.3.3`; set `spec.components.tiproxy.version` to pick another one from
[definition/versions.yaml](definition/versions.yaml). It is not ordered against the TiDB
components, but downgrades are still rejected. Other settings go in
`spec.components.tiproxy.parameters.config` as TOML
([TiProxy configuration](https://docs.pingcap.com/tidb/stable/tiproxy-configuration)).

With [TLS](#security) on, TiProxy serves MySQL clients over TLS with a certificate for
`<instance>-tiproxy` (plus any `additionalNames`) signed by the CA in the connection Secret (client
certificates are optional, as with TiDB) and connects to TiDB over TLS as well. It uses mTLS
towards PD and TiDB's status port and serves its API (and metrics) over https. With `requireTLS` it
passes plaintext clients on to TiDB, which refuses them.

**Session migration needs a shared signing certificate.** TiProxy moves a session with a token
the old TiDB node signs and the new one verifies, so all TiDB nodes need the same certificate. The
provider issues one into `<instance>-session-token-signing-secret` (also without TLS) and turns on
TiDB Operator's `SessionTokenSigning` feature gate, which mounts it into TiDB. TiDB Operator only
lets feature gates change on a `Cluster` that already has `FeatureModification` on, so:

- an Instance **created with TiProxy** gets both gates (`FeatureModification`,
  `SessionTokenSigning`) from the start, and nothing restarts;
- turning TiProxy **on for an existing Instance** first turns on `FeatureModification`, which
  updates the operator's resources in place without restarting any pod. Once every TiDB node
  carries it, the provider turns on `SessionTokenSigning`, and the operator **replaces the TiDB
  pods one at a time** (a new pod starts before an old one stops). TiProxy balances connections
  from the start, but sessions on the TiDB pods that predate the signing certificate cannot be
  migrated, so this one roll closes them. Expect the Instance not to be `Ready`, while it stays `Available`, until it is done.

The gates and the signing certificate stay when TiProxy is turned off, so turning it on again
does not restart TiDB.

**TiDB waits for TiProxy when it stops.** TiProxy moves a session only between transactions, and
only while its TiDB node still runs. When a TiDB pod stops, TiDB Operator first lets it serve for
10 more seconds, then TiDB reports itself unhealthy for
[`graceful-wait-before-shutdown`](https://docs.pingcap.com/tidb/stable/tidb-configuration-file#graceful-wait-before-shutdown-new-in-v50)
seconds, which is when TiProxy moves the sessions away, and then closes the connections left. TiDB
defaults it to `0`, which leaves TiProxy no time, so along with `SessionTokenSigning` the provider
sets `graceful-wait-before-shutdown = 15` in the TiDB config. TiDB Operator kills a TiDB pod 30
seconds after it starts stopping, so 15 leaves TiDB the last 5 seconds to close what is left.
Set `graceful-wait-before-shutdown` in the TiDB `config` yourself to use another value (PingCAP
recommends 10 seconds more than your longest transaction; values above 20 are cut short).

The provider only adds the setting when TiDB restarts anyway: on an Instance created with TiProxy,
and in the same step that turns on `SessionTokenSigning` on an existing one, so both land in one
roll. Like the gates, it stays when TiProxy is turned off.

### Monitoring

Monitoring is configured through `MonitoringDestination`s: each entry of
`spec.monitoring.destinations` sends the instance's metrics to one destination.

```yaml
spec:
  monitoring:
    destinations:
      - name: metrics
        destinationRef:
          name: victoriametrics
```

The provider declares its monitoring contract in
[definition/monitoring.yaml](definition/monitoring.yaml): PD, TiKV, TiDB, TiFlash and TiProxy
serve Prometheus metrics natively, so no exporter is run and there is no operator-native
integration such as PMM. The provider publishes one endpoint per metrics port of every component
that has a ready pod in `status.monitoring.sources`, whether or not a destination is listed:

| Component | Kind | Port | Path |
|---|---|---|---|
| PD | `tidb.pd` | `client` | `/metrics` |
| TiKV | `tikv` | `status` | `/metrics` |
| TiDB | `tidb` | `status` | `/metrics` |
| TiFlash | `tidb.tiflash` | `metrics`, `proxy-metrics` | `/metrics` |
| TiProxy | `tidb.tiproxy` | `api` | `/api/metrics` |

The class's extension (for example
[monitoring-victoriametrics](https://github.com/openeverest/monitoring-victoriametrics) or
[monitoring-prometheus](https://github.com/openeverest/monitoring-prometheus)) creates the scrape
resources from these endpoints. With [mTLS](#security) every metrics port requires a client
certificate, so the endpoints are https and name the cluster client certificate
(`<instance>-cluster-client-secret`) the scraper presents, and the server name each component's
certificate carries (`<instance>-<component>`).

`kubectl get monitoringbindings` lists one binding per destination entry, and the
instance's `MonitoringConfigured` condition reports whether every entry is configured.

### Security

TLS is set in `spec.parameters.tls`, the same shape every OpenEverest provider uses. New
Instances from the UI use `preferTLS`; an Instance without the field is plaintext.

```yaml
spec:
  parameters:
    tls:
      mode: preferTLS           # disabled (default) | preferTLS | requireTLS
      issuer:                   # optional, needs cert-manager
        name: corp-ca
        kind: ClusterIssuer     # or Issuer (default), in the Instance's namespace
      additionalNames:          # optional extra DNS names for the MySQL certificates
        - tidb.example.com
```

| Mode | Effect |
|---|---|
| `disabled` | Plaintext everywhere |
| `preferTLS` | PD, TiKV, TiDB, TiFlash and [TiProxy](#tiproxy) authenticate each other with mTLS; MySQL clients can connect over TLS |
| `requireTLS` | As `preferTLS`, and TiDB refuses plaintext clients (`require_secure_transport`), also through TiProxy |

- `disabled` can only be chosen when the Instance is created: TiDB Operator does not switch a
  running cluster between plaintext and TLS. `preferTLS` and `requireTLS` can be swapped anytime;
  the provider sets TiDB's `require_secure_transport` global variable over SQL once TiDB serves TLS
  (TiDB 8.5 ignores the config-file setting), without a restart.
- `issuer` is chosen at creation and cannot change afterwards.
- `additionalNames` are DNS names (wildcards such as `*.db.example.com` allowed, no IP addresses)
  added to TiDB's and TiProxy's MySQL certificates, for clients that reach TiDB through your own
  DNS or a LoadBalancer. Changing them on a running Instance reissues those certificates and
  restarts TiDB, so it waits in `status.pendingMaintenance` until you approve its token
  (`spec.maintenance.approved: tls-names-<hash>`, or `autoApproveUpTo: RollingRestart`);
  TiProxy picks up its new certificate without a restart.
- `certificateSecretName`, which other providers offer, is not: TiDB Operator mounts a fixed
  Secret per component, so one user Secret can't serve them all. Use an `issuer` instead.

#### Where the certificates come from

1. With `issuer`, cert-manager issues every certificate from your issuer. It must write the CA
   into the Secrets (`ca.crt`), as CA and Vault issuers do; ACME issuers cannot be used.
   An external issuer is referenced with `group` (for example `awspca.cert-manager.io`).
2. Otherwise, with cert-manager installed, the provider sets up a CA in cert-manager for the
   Instance (a self-signed `Issuer`, a CA `Certificate` `<instance>-tls-ca` and a CA `Issuer`) and
   has cert-manager issue the rest.
3. Without cert-manager, the provider generates the CA (`<instance>-tls-ca`) and every certificate
   itself.

The source is recorded on the TiDB `Cluster` (`tidb.openeverest.io/tls-certificates`) and kept
for the life of the Instance. Either way the certificates land in the Secrets the operator
mounts: `<instance>-{pd,tikv,tidb,tiflash}-cluster-secret`, `<instance>-cluster-client-secret`
(used by the operator and by BR backups) and `<instance>-tidb-server-secret` (TiDB's MySQL
certificate). While [TiProxy](#tiproxy) is enabled there are also `<instance>-tiproxy-cluster-secret`,
`<instance>-tiproxy-server-secret` (TiProxy's MySQL certificate) and `<instance>-tiproxy-tidb-secret`
(TiProxy's client certificate towards TiDB), plus `<instance>-session-token-signing-secret` with or
without TLS. They are deleted with the Instance.

With TLS, the connection Secret `<instance>-conn` carries the CA as `ca.crt`, and the published
host is in TiDB's (or TiProxy's) certificate, so clients can verify both:

```bash
kubectl get secret <instance>-conn -o jsonpath='{.data.ca\.crt}' | base64 -d > ca.crt
mysql -h <host> -P 4000 -u root -p --ssl-mode=VERIFY_IDENTITY --ssl-ca=ca.crt
```

With mTLS, [monitoring](#monitoring) scrapes over https with the cluster client certificate.

> [!NOTE]
> The certificates are valid for ten years and are not rotated yet: TiDB Operator does not
> reload its own client certificate, and TiDB only picks up a new MySQL certificate after
> `ALTER INSTANCE RELOAD TLS`. If your issuer caps certificates at a shorter lifetime,
> cert-manager renews them earlier; restart TiDB Operator after a renewal and run
> `ALTER INSTANCE RELOAD TLS` on each TiDB.

#### Bring your own CA

Sign the certificates with your company CA through a cert-manager `ClusterIssuer`, and add the
name clients use:

```yaml
apiVersion: cert-manager.io/v1
kind: ClusterIssuer
metadata:
  name: corp-ca
spec:
  ca:
    secretName: corp-ca          # tls.crt, tls.key of your CA, in the cert-manager namespace
---
apiVersion: core.openeverest.io/v1alpha1
kind: Instance
metadata:
  name: orders
spec:
  providerRef:
    name: tidb
  parameters:
    tls:
      mode: requireTLS
      issuer:
        name: corp-ca
        kind: ClusterIssuer
      additionalNames:
        - orders.db.example.com
  topology:
    type: cluster
  # components: ...
```

Point `orders.db.example.com` at TiDB's (or TiProxy's) LoadBalancer address, and clients that
trust your CA connect with `--ssl-mode=VERIFY_IDENTITY`.

#### Migrating from `spec.topology.parameters.tls`

Releases up to v0.3.0 took TLS as `spec.topology.parameters.tls` (`cluster`, `client`,
`certManager`). Those fields are gone: an Instance that still carries them fails validation
until it is moved. The TiDB cluster keeps running meanwhile.

| Old settings | New |
|---|---|
| `cluster: true, client: true` | `mode: preferTLS` |
| `cluster: true, client: false` | `mode: preferTLS` (TiDB restarts to serve MySQL TLS) |
| `cluster: false, client: true` | `mode: disabled` (TiDB restarts without MySQL TLS) |
| `cluster: false, client: false`, or no `tls` | `mode: disabled`, or leave it out |
| `certManager.issuerRef: {name, kind}` | `issuer: {name, kind}` |
| `certManager.enabled: true` without `issuerRef` | nothing: cert-manager is used while it is installed |

TLS between components can't change on a running cluster, so `cluster: false` only maps to
`disabled`. For example:

```bash
kubectl patch instance <instance> --type merge \
  -p '{"spec":{"parameters":{"tls":{"mode":"preferTLS"}},"topology":{"parameters":null}}}'
```

Instances whose certificates the provider generated keep them; ones issued by cert-manager keep
their issuer.

## Topologies

| Topology | Default | Description |
|---|---|---|
| `cluster` | ✅ | Standard distributed TiDB: PD + TiKV + TiDB, optionally TiFlash and TiProxy |

## Versions

| Version bundle | Default | Components |
|---|---|---|
| `8.5.8` | ✅ | PD / TiKV / TiDB / TiFlash `v8.5.8`, TiProxy `v1.3.3` |
| `7.5.8` |  | PD / TiKV / TiDB / TiFlash `v7.5.8`, TiProxy `v1.3.3` |
| `8.5.2` *(deprecated)* |  | PD / TiKV / TiDB / TiFlash `v8.5.2`, TiProxy `v1.3.3` |
| `7.5.5` *(deprecated)* |  | PD / TiKV / TiDB / TiFlash `v7.5.5`, TiProxy `v1.3.3` |

Source of truth: [definition/versions.yaml](definition/versions.yaml). Each bundle pins the TiDB
components to the same TiDB release, and TiProxy to a release of its own version line (`v1.3.3`
or `v1.3.2` via `spec.components.tiproxy.version`); the user selects one via `Instance.spec.version`.

Bundles track the TiDB LTS lines at their latest patch. Superseded bundles stay so existing
Instances keep working, but are deprecated: such Instances get a `ComponentVersionDeprecated`
condition. Move them to the newer bundle of their line (e.g. `8.5.2` → `8.5.8`), a rolling
upgrade.

## Configuration

- **Chart values:** [charts/provider-tidb/values.yaml](charts/provider-tidb/values.yaml) — provider
  deployment settings and the bundled `operator` subchart values.
- **Instance parameters:** per-component `config` (inline TOML) and per-topology parameters,
  defined under [definition/](definition/) and published on the `Provider` resource
  (`kubectl get provider tidb -o yaml`). The provider rejects an Instance that does not match
  them (see [Validation](#validation)), and the UI checks the form against them as you type.

### Validation

The provider validates an `Instance` when it is written, through its admission webhook, and again
before every reconcile:

```console
$ kubectl apply -f instance.yaml
The Instance "orders" is invalid: spec.components[pd].replicas: Invalid value: 2: pd replicas must be an odd number, got 2
```

- **Checked at admission:** the published parameter schemas, the version catalog and the
  provider's rules about the Instance itself: the name length, the required components, an odd
  PD count, valid component versions in TiDB's upgrade order and the TLS settings (mode,
  issuer, DNS-only `additionalNames`; switching TLS on or off, or changing the issuer, of an
  existing Instance) and where `spec.userSecretRef` may be set (only on a new Instance, not with
  `spec.dataSource`).
- **Checked against the running cluster:** changes the live TiDB groups cannot take (a
  downgrade, a TiKV scale-in below PD's `max-replicas`, a TiKV memory limit below the minimum, a
  smaller volume, turning TLS on or off, a new issuer), cert-manager's CRDs when
  `tls.issuer` asks for them, and the root password Secret of `spec.userSecretRef` until the
  cluster has taken its password. These never block a write: at admission they are
  warnings, which `kubectl` prints, and the provider then holds the change back, reporting it in
  the `Instance`'s `Ready` condition with reason `InvalidReference` until it is reverted or the
  CRD is installed.
- **In a pull request:** run `kubectl apply --dry-run=server -f <instance>.yaml` in CI to get the
  same errors and warnings without changing anything.

### TiKV memory and disk

TiKV needs a memory limit of at least **4Gi**; the provider rejects a smaller one on a new Instance
or when the limit changes. About 2.5 GiB of it is TiKV's own runtime: at startup TiKV caches its
binary's debug info so it can print a stack trace if it panics, and keeps it for the life of the
process. TiKV doesn't count that when it sizes its caches from the limit (block cache 45%,
`memory-usage-limit` 75%), so with a small limit it is OOM-killed under light load.

For a limit below 8Gi the provider therefore sizes TiKV's memory from what remains after 2.5 GiB,
with TiKV's own ratios: `storage.block-cache.capacity` 45%, `rocksdb.write-buffer-limit` (all
memtables) 15%, and `memory-usage-limit` 2.5 GiB plus 75%. From 8Gi up TiKV's defaults leave enough
room and are used as they are. To size TiKV yourself, set any of these three keys in
`spec.components.tikv.parameters.config`; the provider then sets none of them.

TiKV keeps `max(5% of the disk, storage.reserve-space)` free and rejects writes (`tikv disk
full`) once less is available. `reserve-space` defaults to 5 GiB, half of a 10Gi volume, so for
TiKV volumes below 100Gi the provider sets it to 1 GiB unless your config sets it.

## Development

Requires Go (see [go.mod](go.mod)), Docker, Helm, kubectl, and a Kubernetes cluster you can
reach. [dev/README.md](dev/README.md) covers the environment end to end: the recommended
local k3d setup, running against a cluster you already have, and every `dev/.env` setting.

```bash
make dev-up             # local cluster + Tilt dev environment (see dev/README.md)
make generate           # RBAC, provider spec, Helm chart sync, OpenEverest stamp
make run                # run the provider locally against the cluster
make test-unit
make test-integration   # chainsaw suites under test/integration/
make dev-down
```

`make help` lists every target. `make verify` fails when generated files are stale or the chart
is not stamped with the OpenEverest the provider is built against — run `make generate` and
commit the result.

The provider contract (`Validate` / `Sync` / `Status` / `Cleanup`), RBAC markers, watches,
code generation, and the backup/restore interfaces are documented once for all providers in
[PROVIDER_DEVELOPMENT.md](https://github.com/openeverest/provider-sdk/blob/main/PROVIDER_DEVELOPMENT.md).

### Layout

| Path | Purpose |
|---|---|
| `cmd/provider/` | Entry point |
| `internal/provider/` | `ProviderInterface` implementation (Sync/Validate/Status/Cleanup), RBAC markers |
| `internal/common/` | Component name constants |
| `definition/` | Provider identity, component types, versions, topologies |
| `charts/provider-tidb/` | Helm chart — bundles the operator subchart and TiDB `crds/`; `generated/`, the `Chart.yaml` stamp, `templates/_openeverest_contract.tpl` and `templates/openeverest-compat-check.yaml` are produced by `make generate` |
| `config/rbac/role.yaml` | Generated `ClusterRole` — do not edit |
| `test/integration/` | Chainsaw suites (see its `README.md`) |
| `test/vars.sh` | Pinned operator and engine versions used by tests |
| `examples/` | Example `Instance` resources |
| `dev/` | Tilt dev environment, `.env` configuration, k3d cluster config |
| `.github/workflows/` | CI: lint, build, unit and integration tests, release |

### Testing

- **Unit tests** — `make test-unit` (mapping helpers + the provider-runtime conformance suite,
  which asserts every UI-schema field is reconciled by `Sync`).
- **Integration tests** — chainsaw suites under `test/integration/`. The `core/` suite exercises
  the full lifecycle: create an `Instance`, assert the provider produces the `Cluster` and
  component groups, simulate operator readiness, assert the `Instance` reports `Ready`, and delete.
  The operator itself is disabled for these tests (readiness is simulated). See
  [test/integration/README.md](test/integration/README.md).
- **CI** — `.github/workflows/ci.yaml` runs lint, build, unit tests, generated-file
  verification, Helm lint, and each integration suite on every pull request.

### Releasing

A release is committed before it is tagged, because the image embeds BackupClasses that
`make generate` stamps with the chart's `appVersion`:

1. `make bump VERSION=X.Y.Z` sets `version` and `appVersion` in `Chart.yaml` and regenerates.
   Add a row for the `X.Y.x` series to the [Compatibility](#compatibility) table if it is new.
2. Commit the result through a pull request and merge it.
3. Tag `vX.Y.Z` on that commit and push the tag. `build.yaml` runs
   `go tool provider-sdk verify --release --version X.Y.Z` before building any image, and
   `release.yaml` publishes the chart and the GitHub release once the image is pushed.

A pre-release (`vX.Y.Z-rc.1`) needs its own `make bump` commit too.

## Troubleshooting

```bash
kubectl logs -n everest-system deploy/provider-tidb -f
```

| Symptom | Where to look |
|---|---|
| `Instance` stuck `Pending`, or `Ready` stays `False` | `kubectl describe instances.core.openeverest.io <name>`: the `Ready` condition's message names the components waited for; then the provider logs |
| No `Provider` resource in the cluster | Is the chart installed? Check the provider deployment logs |
| `Instance` ignored entirely | `spec.providerRef.name` must be `tidb` |
| New provider pod running but never `Ready` | It waits until the installed OpenEverest supports this build: the Warning Event in `kubectl describe provider tidb` says why |
| Provider logs `no matches for kind "TiKVGroup"` | TiDB CRDs missing. The chart's pre-install hook installs them; check the `<release>-crd-installer` Job (and its egress to `crds.url`), or apply them manually: `kubectl apply --server-side -f <crds.url>` |
| Operator pod `CrashLoopBackOff` at startup | The TiDB CRDs must exist before the operator starts (see the row above) |
| Groups created but no pods | Inspect the group/instance status (`kubectl get tidbgroup,tikvgroup,pdgroup`) — the failure is upstream in the operator |
| Storage size raised but PVCs unchanged | The StorageClass must allow volume expansion; check `kubectl get pvc` and the operator logs |
| An edit is applied with a `Warning:` and nothing changes | The provider holds the change back; the `Instance`'s `Ready` condition (reason `InvalidReference`) says why. Typical causes: shrinking storage, a downgrade, scaling TiKV below PD's `max-replicas`, changing TLS after creation, or cert-manager's CRDs not being installed. Revert the change, or install the CRD; see [Validation](#validation) |
| `Backup` stays `Deleting` | The clean job failed to remove its data (the provider logs say why) and TiDB Operator doesn't retry it. Remove the backup's folder from the storage by hand, then `kubectl patch backups.br.pingcap.com <name> --type=json -p '[{"op":"remove","path":"/metadata/finalizers"}]'` |
| `Backup` or `Restore` stays `Running` | `kubectl get jobs` in the Instance's namespace and the BR job's pod logs; the BR `Backup`/`Restore` (`backups.br.pingcap.com`) conditions carry the reason |
| TiProxy runs but does not migrate sessions | `kubectl get cluster.core.pingcap.com <instance> -o jsonpath='{.spec.featureGates}'` must list `SessionTokenSigning`. On an existing Instance the provider adds it only once every TiDB instance lists `FeatureModification` (`kubectl get tidb -o jsonpath='{.items[*].spec.features}'`); see [TiProxy](#tiproxy) |
| TiKV pods restart with `OOMKilled`, or writes fail with `tikv disk full` early | The TiKV memory limit or volume is too small; see [TiKV memory and disk](#tikv-memory-and-disk) |
| Clients cannot log in after a restore | The restored data carries the backed-up cluster's root password; see [Usage](#usage). The Restore's message says when that password is unknown |

## Known issues

- **No certificate rotation** ([#66](https://github.com/openeverest/provider-tidb/issues/66)).
  Certificates are issued for ten years and not renewed (see [Security](#security)).

## Contributing

Issues and pull requests are welcome. See
[PROVIDER_DEVELOPMENT.md](https://github.com/openeverest/provider-sdk/blob/main/PROVIDER_DEVELOPMENT.md)
and the [OpenEverest Code of Conduct](https://github.com/openeverest/openeverest/blob/main/CODE_OF_CONDUCT.md).

## Security

Report vulnerabilities per the
[OpenEverest security policy](https://github.com/openeverest/openeverest/blob/main/SECURITY.md).
Please do not open public issues for security reports.

## License

Apache License 2.0 — see [LICENSE](LICENSE) for details.
