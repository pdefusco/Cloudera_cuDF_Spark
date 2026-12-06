# cuDF for Apache Spark on Runtime 7.3.1: CDE 1.27, and Base linkage

← [Overview](../README.md) · Customer-facing version: [`README-731.md`](../README-731.md) · Runtime 7.1.9: [`README-719.md`](../README-719.md) · Runtime 7.3.2: [`README-732.md`](../README-732.md)

> **Internal engineering write-up.** How the 7.3.1 result was reached, what was checked on the Base
> side, and how it compares to 7.1.9 and 7.3.2. For the customer-facing install guide, see
> [`../README-731.md`](../README-731.md).

The question was whether Runtime 7.3.1 needs the `MapPartitionsRDD` patch that 7.3.2 needs, on CDE
and on Base. 7.3.1 sits between the two: 7.1.9 links as published, 7.3.2 doesn't.

**Outcome: working on CDE, with no patch.** CDE 1.27's 7.3.1 Spark keeps Apache's 7-arg
`MapPartitionsRDD` constructor, so the **OSS RAPIDS jar links as published**. `runtime/Dockerfile.719`
works unchanged with `--build-arg BASE` set to the 7.3.1 runtime. The smoke test passed on its first
run: an A10G, 8 `Gpu*` operators in the final plan, no `NoSuchMethodError`.

**Use RAPIDS 26.10.0 there, not 26.02.0, with `suppressPlanningFailure=true`.** The virtual cluster
loads Iceberg 1.5.2 into every job, and with it in the session 26.02.0 fails every DataSource V2
write, the `noop` sink included, with `IllegalAccessError`, whatever `suppressPlanningFailure` is set
to. 26.10.0 rejects that Iceberg cleanly instead, and with the setting the Iceberg stages run on the
CPU: the Iceberg and Hive table check then passes all 13 steps, checksums matching (§6). This is the
same result as on Base 7.1.9 SP1 and 7.3.2.

**On Base 7.3.1, the stock jar links too, but no GPU job has run.** The CDH parcel's Spark 3 has the
7-arg constructor, and a jar-wide linkage scan finds nothing reachable by default. The test
environment's GPUs were on the ECS workers only, so there were no GPU NodeManagers to run on.

Internal technical prototype, not a supported configuration. The image ships the third-party RAPIDS
jar unmodified.

## 1. Environment

| | |
|---|---|
| Private Cloud | Data Services 1.5.5 SP4 (ECS), in AWS us-east-2 |
| Cloudera Manager | 7.13.2 SP2 |
| Base Runtime | 7.3.1 SP3 (`7.3.1-1.cdh7.3.1.p1100.83035204`) |
| CDE | 1.27.0-b693 |
| CDE Spark runtime base | `dex-spark-runtime-3.5.4-7.3.1.709:1.27.0-b693` |
| CDE `spark-core` | `spark-core_2.12-3.5.4.1.27.731.0-5.jar` |
| CDE Scala / JDK / uid | 2.12.18 / 17.0.20.1 / 1345 (`sparkuser`); Chainguard base OS |
| Base `spark-core` | `spark-core_2.12-3.5.4.7.3.1.1100-24.jar`, in the CDH parcel's `lib/spark3`; Scala 2.12.18 |
| GPU workers | 3 × `g5.8xlarge`, 1× NVIDIA A10G each, ECS only |
| Worker OS / arch / driver | RHEL **9.5**, amd64, NVIDIA 620.70.10 |
| RAPIDS on CDE | `rapids-4-spark_2.12-26.10.0-cuda12.jar` (recommended) and `26.02.0`, `spark354` shim, both **unmodified** |
| RAPIDS on Base (scan only) | `rapids-4-spark_2.12-26.10.0-cuda12.jar`, unmodified |
| Image, 26.10.0 | `pauldefusco/cde-rapids-runtime-3.5.4:26.10.0-7.3.1` (`sha256:86176322da62da774598cb8312da0a92dba1b08b888355a94f246479a21140ea`) |
| Image, 26.02.0 | `pauldefusco/cde-rapids-runtime-3.5.4:26.02.0-7.3.1` (`sha256:6777b1afc01fed6e503213489d606da2dbb849009f3f19642d847b818a990fa9`) |
| CDE resources | `cde-rapids-runtime-731-2610` (26.10.0), `cde-rapids-runtime-731` (26.02.0) |
| Iceberg in the image | 1.5.2 (`iceberg-spark-runtime-3.5_2.12-1.5.2.1.27.731.0-5.jar`), in `/opt/spark/optional-lib` |
| Virtual cluster | `cuDFforSpark` |

Two things about the versions:

- **RHEL 9.5, not 9.6.** On the support matrix, Runtime 7.3.1 SP3 goes up to RHEL 9.5, while Data
  Services 1.5.5 SP4 accepts 9.3 to 9.8. The 9.6 used for the other environments would fail the
  deployment's OS check.
- **CDE's runtime is 7.3.1.709, not the cluster's 7.3.1.1100.** CDE 1.27 ships one 7.3.1 runtime, and
  its Spark (`3.5.4.1.27.731.0-5`) is a different build from the CDH parcel's (`3.5.4.7.3.1.1100-24`).
  Check each one separately.

Read the base image off the live VC, as on 7.1.9:

```bash
kubectl get cm <vcId>-api-cm -n <vcId> -o jsonpath='{.data.dex\.yaml}' | grep -E '^\s*(image|gpuImage):'
```

The VC names `container.repository.cloudera.com/cdp-private/cloudera/dex/dex-spark-runtime-3.5.4-7.3.1.709:1.27.0-b693`.
The build pulled the same tag from `docker-private.infra.cloudera.com/cloudera/dex/`.

## 2. The finding: the ctor is upstream's, on both Spark builds

`javap` against the CDE image's jar (read from the VC's history-server pod, which runs the same image)
and against the CDH parcel's jar on the gateway, `base-master-01`:

```
public org.apache.spark.rdd.MapPartitionsRDD(org.apache.spark.rdd.RDD<T>,
    scala.Function3<org.apache.spark.TaskContext, java.lang.Object, scala.collection.Iterator<T>, scala.collection.Iterator<U>>,
    boolean, boolean, boolean, scala.reflect.ClassTag<U>, scala.reflect.ClassTag<T>);
```

| Spark build | Where | ctor |
|---|---|---|
| Cloudera `3.5.4.1.27.731.0-5` | **CDE 1.27, 7.3.1 runtime** | **7 args, links**; smoke test passed |
| Cloudera `3.5.4.7.3.1.1100-24` | **Base 7.3.1 SP3, CDH parcel** | **7 args, links**; linkage scan, §7 |
| Cloudera `3.5.4.7.3.1.200-*`, `3.5.4.7.3.1.500-*` | Base 7.3.1 maven repository, before the deploy | 7 args |
| Cloudera `3.5.4.127.354.7191000.0-30` | 7.1.9 SP2 CHF4 / CDE 1.27 | 7 args, links |
| Cloudera `3.5.4.1.26.732.0-45` | 7.3.2 / CDE 1.26 | 8 args (`scala.Option` isDeterministic), fails |
| Cloudera `3.5.4.7.3.2.0-957` | 7.3.2 Base, CDH parcel | 8 args, fails |

So on the 3.5.4 builds measured so far, the `isDeterministic` parameter first appears in 7.3.2. This
fits the CAI comparison in
[`docs/oss-rapids-vs-cloudera-spark.md`](../docs/oss-rapids-vs-cloudera-spark.md#why-this-matters-the-cai-comparison),
which works on a 7.3.1-era Spark. That page's CAI build, `3.5.4.1.25.731.0-41` (CDE 1.25), still
hasn't been measured itself. Treat this as more evidence, not as a rule: the parameter lands per
build, and 7.1.9's bundled Spark 3.3.2 has it.

7.3.1 GA (7.3.1.0) ships Spark 3.4.1, not 3.5.4. These results apply from 7.3.1.200 on.

## 3. Cloudera's GPU image: NotFound

The VC's `dex.yaml` has `gpuAccelerationEnabled: true` and names
`container.repository.cloudera.com/cdp-private/cloudera/dex/dex-spark-runtime-gpu-3.5.4-7.3.1.709:1.27.0-b693`
as `gpuImage`. A probe pod on the cluster failed to pull it with
`rpc error: code = NotFound`, the same result as for the 7.3.2 GPU image on 1.26. The CPU image at the
same path pulls fine: the VC's history server runs on it. So, as on 7.3.2, the custom runtime is the
only route.

## 4. Steps

### 4.1 GPU virtual cluster (same as 7.3.2 and 7.1.9)

```bash
cdp de update-service --cluster-id <clusterId> --gpu-requests 3
python scripts/create_vc_gpu.py --cluster-id <clusterId> --name cuDFforSpark --dry-run   # then send it
scripts/verify_gpu_vc.sh <vcId>
```

The VC reached `AppInstalled` in about 5.5 minutes, with `gpuAccelerationEnabled: true` and
`sparkVersion` 3.5.4. The create-time rules from [`README-732.md`](../README-732.md) §5 still apply.

The workstation's CDP CLI 0.9.164 rejects `update-service --gpu-requests` as an unknown option. The
0.9.162 BETA bundled in the deployment's execution-environment image has it, so the update ran from
there. TLS for the `cdp de` calls was verified with `--ca-bundle <the deployment's Caddy root CA>`
rather than turned off with `--no-verify-tls`.

### 4.2 Build, push, register, submit

```bash
cd runtime
curl -fL --retry 3 -O \
  https://repo1.maven.org/maven2/com/nvidia/rapids-4-spark_2.12/26.02.0/rapids-4-spark_2.12-26.02.0-cuda12.jar
# sha1 b78acd49b270bbe09769d85c01c4198a370f4eb3, matching Maven Central

docker build --platform linux/amd64 -f Dockerfile.719 \
  --build-arg BASE=docker-private.infra.cloudera.com/cloudera/dex/dex-spark-runtime-3.5.4-7.3.1.709:1.27.0-b693 \
  -t pauldefusco/cde-rapids-runtime-3.5.4:26.02.0-7.3.1 .
docker push pauldefusco/cde-rapids-runtime-3.5.4:26.02.0-7.3.1
cd ..

cde --config-profile <profile> resource create \
  --name cde-rapids-runtime-731 --type custom-runtime-image --image-engine spark3 \
  --image pauldefusco/cde-rapids-runtime-3.5.4:26.02.0-7.3.1

CDE_PROFILE=<profile> RUNTIME_RESOURCE=cde-rapids-runtime-731 ./scripts/submit_rapids_smoke_test.sh
cde --config-profile <profile> run logs --id <runId> --type driver/stdout --follow=false
```

The build printed `upstream MapPartitionsRDD ctor OK`. Nothing in `Dockerfile.719` or the submit
script had to change; only `BASE`, the tag and the resource name did. The image's `/opt/spark/jars`
then holds `rapids-4-spark_2.12-26.02.0-cuda12.jar`, `spark-core_2.12-3.5.4.1.27.731.0-5.jar` and
`scala-library-2.12.18.jar`, and the image runs as uid 1345.

The 26.10.0 image is the same build with the version passed through. `Dockerfile.719` and the submit
script both take `RAPIDS_VERSION` (default `26.02.0`), because the jar's in-image filename carries
the version and `extraClassPath` has to name it:

```bash
curl -fL --retry 3 -O \
  https://repo1.maven.org/maven2/com/nvidia/rapids-4-spark_2.12/26.10.0/rapids-4-spark_2.12-26.10.0-cuda12.jar
# sha1 90165f53f7923091681e372bcc450e7ba17ede5f, matching Maven Central
docker build --platform linux/amd64 -f Dockerfile.719 \
  --build-arg BASE=docker-private.infra.cloudera.com/cloudera/dex/dex-spark-runtime-3.5.4-7.3.1.709:1.27.0-b693 \
  --build-arg RAPIDS_VERSION=26.10.0 \
  -t pauldefusco/cde-rapids-runtime-3.5.4:26.10.0-7.3.1 .

cde --config-profile <profile> resource create \
  --name cde-rapids-runtime-731-2610 --type custom-runtime-image --image-engine spark3 \
  --image pauldefusco/cde-rapids-runtime-3.5.4:26.10.0-7.3.1
CDE_PROFILE=<profile> RUNTIME_RESOURCE=cde-rapids-runtime-731-2610 RAPIDS_VERSION=26.10.0 \
  ./scripts/submit_rapids_smoke_test.sh
```

Check the jar inside the built image (`ls /opt/spark/jars/rapids-*`) before pushing. A `COPY` of the
wrong file under the right tag builds without complaint.

## 5. Verified output

Run 1, `succeeded`, runtime resource `cde-rapids-runtime-731`, app `spark-1087133082e44f66837bb15f6c9873a0`:

```
  spark.shuffle.manager                                = com.nvidia.spark.rapids.spark354.RapidsShuffleManager
  spark.rapids.shims-provider-override                 = com.nvidia.spark.rapids.shims.spark354.SparkShimServiceProvider

  host=rapids-smoke-test-beb320a24839620e-exec-1  gpu=0, NVIDIA A10G

AdaptiveSparkPlan isFinalPlan=true
+- == Final Plan ==
   GpuColumnarToRow false, [loreId=43]
   +- GpuTopN(limit=5, orderBy=[k#2 ASC NULLS FIRST], output=[k#2,n#13L,sum_v#15,avg_v#17], offset=0)
      +- GpuHashAggregate (keys=[k#2], functions=[gpucount(1, false), gpubasicsum(v#5, DoubleType, false), avg(v#5, DoubleType, false)], …)
         +- GpuShuffleCoalesce 1073741824, [loreId=40]
            +- GpuCustomShuffleReader coalesced
               +- ShuffleQueryStage 0
                  +- GpuColumnarExchange gpuhashpartitioning(k#2, 200, Murmur3Mode), ENSURE_REQUIREMENTS, …
                     +- GpuHashAggregate (keys=[k#2], functions=[partial_gpucount(1, false), …])
                        +- GpuProject [cast((id#0L % 1000) as int) AS k#2, cast(((id#0L * 7) % 99991) as double) AS v#5], true
                           +- GpuRange (0, 20000000, step=1, splits=24)

VERDICT
  plugin configured : True
  plan finalized    : True
  Gpu* operators    : 8  ['GpuColumnarExchange', 'GpuColumnarToRow', 'GpuCustomShuffleReader',
                          'GpuHashAggregate', 'GpuProject', 'GpuRange', 'GpuShuffleCoalesce', 'GpuTopN']
  PASS: RAPIDS executed operators on the GPU.
```

Run 8, the same smoke test on the 26.10.0 image (`cde-rapids-runtime-731-2610`, `RAPIDS_VERSION=26.10.0`),
also `PASS`, with the same 8 operators on the same plan shape.

The same plan shape as 7.3.2 run 6 and 7.1.9 run 2, with no CPU operator below `GpuColumnarToRow`.
The first row (`k=0, n=20000, sum_v=999715058.0, avg_v=49985.7529`) matches the same sum computed
independently on the CPU.

## 6. Iceberg and Hive tables on CDE

### 6.1 Every job loads Iceberg 1.5.2

The VC's `dex.yaml` has `icebergEnabled: true`, and a probe job showed what that puts into every
Spark 3 session, whether or not the job uses Iceberg:

| Setting | Value |
|---|---|
| `spark.sql.extensions` | `com.qubole.spark.hiveacid.HiveAcidAutoConvertExtension,org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions` |
| `spark.sql.catalog.spark_catalog` | `org.apache.iceberg.spark.SparkSessionCatalog`, `type=hive` |
| `spark.driver.extraClassPath`, `spark.executor.extraClassPath` | `/opt/spark/optional-lib/iceberg-spark-runtime.jar:/opt/spark/optional-lib/iceberg-hive-runtime.jar` |
| `spark.hadoop.iceberg.engine.hive.enabled` | `true` |

The jars are Iceberg 1.5.2. RAPIDS supports only Iceberg 1.6 and later, so this is the situation
that broke DataSource V2 queries on Base ([`README-719-base.md` §5](../README-719-base.md#5-choose-how-rapids-sessions-handle-iceberg)), and a
custom runtime's `extraClassPath` is appended to these, not substituted for them.

### 6.2 The check

[`jobs/rapids_iceberg_check.py`](../jobs/rapids_iceberg_check.py) is the CDE version of
`base/iceberg_check.sh`: 30M rows written to Parquet, then the same rows through an Iceberg table and
a Hive (Parquet) table, each created, read with an exact checksum, appended to and counted. A Python
`QueryExecutionListener` keeps the executed plan of each step, writes included, and the job prints the
`Gpu*` operators of each one. It exits 1 if any step fails.

```bash
JOB_FILE=jobs/rapids_iceberg_check.py CDE_PROFILE=<profile> RUNTIME_RESOURCE=cde-rapids-runtime-731-2610 \
  RAPIDS_VERSION=26.10.0 ./scripts/submit_rapids_smoke_test.sh \
  --conf spark.rapids.sql.suppressPlanningFailure=true
```

The CPU control is the same job on the VC's default runtime, without the RAPIDS settings:
`cde spark submit jobs/rapids_iceberg_check.py --driver-memory 4g --executor-memory 8g --executor-cores 4
--conf spark.dynamicAllocation.enabled=false --conf spark.executor.instances=2`.

### 6.3 Results

| Run | RAPIDS | `suppressPlanningFailure` | Status | Failed steps |
|---|---|---|---|---|
| 3 | none, CPU control | – | succeeded | none |
| 4 | 26.02.0 | `true` | failed | `noop-write`, `iceberg-create`; the other Iceberg steps then find no table |
| 5 | 26.02.0 | `false` | failed | the same six |
| **6** | **26.10.0** | **`true`** | **succeeded** | **none** |
| 7 | 26.10.0 | `false` | failed | the same six |

The errors:

| RAPIDS | `noop-write` | `iceberg-create` |
|---|---|---|
| 26.02.0 | `IllegalAccessError: failed to access class org.apache.iceberg.spark.source.SparkWrite from class org.apache.iceberg.spark.source.GpuSparkWrite$` | `IllegalAccessError: failed to access class org.apache.iceberg.spark.source.SparkBatchQueryScan from class org.apache.iceberg.spark.source.GpuSparkScan` |
| 26.10.0, `false` | `UnsupportedOperationException: Unsupported Iceberg version: 1.5.2` | the same |

Both match Base, and the cause is the one worked out there
([`README-719-base.md` §3.5](README-719-base.md), engineering notes): 26.02.0's `GpuSparkWrite` and `GpuSparkScan` are
declared in Iceberg's package to reach its package-private classes, but are loaded by RAPIDS's
ShimLoader class loader rather than the one that loaded Iceberg, so they're in a different runtime
package. `IllegalAccessError` is a `LinkageError`, which `suppressPlanningFailure` doesn't catch.
26.10.0 checks the Iceberg version first and throws an ordinary exception, which the setting turns
into a CPU fallback.

In every RAPIDS run, the Parquet and Hive steps ran on the GPU and were correct: `GpuFileGpuScan`,
`GpuHashAggregate`, `GpuInsertIntoHadoopFsRelationCommand`, `GpuCreateDataSourceTableAsSelectCommand`.

Run 6, step by step (summary of each final plan):

| Step | Result | Where it ran |
|---|---|---|
| `parquet-write`, `parquet-read-agg` | n=30,000,000, sum_k=449,999,985,000,000 | GPU |
| `noop-write` | ok | CPU, scan included: the whole plan sits under the V2 write |
| `iceberg-create` (`writeTo(...).create()`) | ok, provider `iceberg` | CPU (`AtomicCreateTableAsSelect`) |
| `iceberg-read-agg` | same checksum as Parquet | Iceberg `BatchScan` and the partial aggregate on CPU; `GpuRowToColumnar` after the first shuffle, then GPU |
| `iceberg-append` | ok | the input (`GpuFileGpuScan`, `GpuLocalLimit`, `GpuGlobalLimit`) on GPU; `AppendData` on CPU |
| `iceberg-count` | 30,001,000 | as for the read |
| `hive-create`, `hive-read-agg`, `hive-insert`, `hive-count` | same checksum; 30,001,000 | GPU |

So with 26.10.0 Iceberg works, but its scans and writes get no GPU speed-up, and a stage that starts
from an Iceberg scan stays on the CPU up to the first shuffle. Iceberg on the GPU needs Iceberg 1.6 or
later in the session, which this CDE release doesn't ship.

Two things about reading the results:

- **A short run's output can be in `submitter/stdout`.** For a while after the run ends,
  `run logs --type driver/stdout` can return nothing; `--type submitter/stdout` has the tail of the
  driver's output by then, and `driver/stdout` appears a few minutes later.
- **Step results, not the job status.** Run 6 is the only RAPIDS run marked `succeeded`, but runs 4,
  5 and 7 still ran every Parquet and Hive step on the GPU correctly.

## 7. Base 7.3.1: linkage only

The Base cluster has no Spark 3 service in Cloudera Manager, but the CDH parcel carries Spark 3 in
`lib/spark3` and the client config in `/etc/spark3/conf`, which is all `base/` needs.

- **The shim override is still required.** Without it, RAPIDS refuses the build string: "does not
  support Spark build 3.5.4.7.3.1.1100-24". With it, the plugin initialises:
  `Overriding Spark shims provider to com.nvidia.spark.rapids.shims.spark354.SparkShimServiceProvider`,
  `RAPIDS Accelerator 26.10.0 using cudf 26.10.1`.
- **`base/linkage_scan.sh` on the stock 26.10.0 jar**, against `lib/spark3/jars` plus the client
  `classpath.txt`:

  | | Total | Delta/Iceberg/Databricks only | Unreachable only | To triage |
  |---|---:|---:|---:|---:|
  | Missing members | 247 | 98 | 145 | **4** |
  | Missing classes | 243 | 233 | 10 | **0** |
  | Unverified (inherited from a JDK class) | 14 | – | 1 | 13 |

  In scope: 6,459 of 22,400 classes, 5,867 reachable. External Spark member references: 4,834 unique,
  3,699 resolve.

  The four to triage are the same four as on 7.3.2 after the patch: the two `FileScan` filter
  accessors (DataSource V2 file scans only) and the two push-based-shuffle members (the shading
  bug; push-based shuffle is off by default). See
  [`docs/linkage-scan.md`](../docs/linkage-scan.md#runtime-731-base-spark-3-on-yarn). There's **no
  `MapPartitionsRDD` miss**, which is the difference between this stock jar on 7.3.1 and the stock jar
  on 7.3.2.
- So Base 7.3.1 is set up like Base 7.1.9 SP1 ([`README-719-base.md`](../README-719-base.md)): the
  shim override, the Kryo registrator, the Iceberg handling, and no `base/patch_rapids_jar.sh`. The
  Iceberg version in the 7.3.1 parcel wasn't checked.

## 8. What got in the way (none of it GPU-related)

The same three prerequisites as on 7.1.9, from
[`docs/cde-pvc-prerequisites.md`](../docs/cde-pvc-prerequisites.md):

- **`421 Misdirected Request`.** Didn't happen: the deployment's Caddy template already carries the
  `tls_server_name {http.request.host}` fix.
- **`authorization policy denies`.** The DE resource role was missing. The grant went through
  `cdpcurl` against the PVC control plane's `/api/v1/iam/assignUserResourceRole`, as on 7.1.9, and
  took effect within the 5-minute `dex-authz` cache.
- **`keytab is not present`.** This time the keytab went up through CDE's REST API instead of the UI:
  a Knox token from the service host's `/gateway/authtkn/knoxtoken/api/v1/token`, then a multipart
  `POST /user-auth/api/v1/kerberos` with `principal` and `file`, which returned 201. The keytab was
  generated on FreeIPA with `ktutil … -f`, checked with `kinit -kt`, and deleted from both machines
  after the upload. The commands are in the prerequisites doc, §2.

## 9. Compared with 7.1.9 and 7.3.2

| | 7.1.9 / CDE 1.27 | **7.3.1 / CDE 1.27** | 7.3.2 / CDE 1.26 |
|---|---|---|---|
| CDE `spark-core` | `3.5.4.127.354.7191000.0-30` | `3.5.4.1.27.731.0-5` | `3.5.4.1.26.732.0-45` |
| `MapPartitionsRDD` ctor | 7 args | 7 args | 8 args |
| Dockerfile | `Dockerfile.719` | `Dockerfile.719` + `--build-arg BASE` (+ `RAPIDS_VERSION`) | `Dockerfile` (patcher) |
| RAPIDS jar | 26.02.0, unmodified | 26.10.0, unmodified (26.02.0 links, but fails V2 writes) | 26.02.0, 2 classes recompiled |
| Iceberg in every job | not checked | 1.5.2; CPU fallback with 26.10.0 + `suppressPlanningFailure` | none in the image |
| Cloudera GPU image | not probed | NotFound | NotFound |
| Base `spark-core` | `3.5.4.3.5.7191000.0-30` (SPARK3 parcel) | `3.5.4.7.3.1.1100-24` (CDH parcel) | `3.5.4.7.3.2.0-957` (CDH parcel) |
| Base needs `patch_rapids_jar.sh` | no | no | yes |

## 10. Still open on 7.3.1

- **A GPU run on Base.** It needs GPU NodeManagers, which means a Base-only environment like the 7.3.2
  one (`g5.4xlarge` NodeManagers, cgroup v1). Then `base/benchmark.sh` and `base/iceberg_check.sh` as
  in [`README-732-base.md`](../README-732-base.md).
- **Linkage beyond `MapPartitionsRDD` in the CDE image.** The jar-wide scan ran against the Base Spark
  build, not CDE's. `base/linkage_scan.sh` can be pointed at a copy of the image's `/opt/spark/jars`.
- **Iceberg on the GPU.** Settled for correctness (§6), not for speed: with Iceberg 1.5.2 in every
  job, Iceberg scans and writes stay on the CPU. Whether a job can bring its own Iceberg 1.6+ in place
  of the VC's, without breaking the Hive Metastore catalog, hasn't been tried.
- **An Iceberg-free conf on CDE.** The second Base option, a session without Iceberg, would mean
  overriding `spark.sql.extensions`, `spark_catalog` and the `extraClassPath` the VC sets. Not tried;
  with 26.10.0 and `suppressPlanningFailure=true` it isn't needed.
- **The real workload.** As on the other versions, the smoke test and the table check prove linkage,
  plan conversion and correctness, not a production ETL. Nothing has been benchmarked on CDE 7.3.1.
