# What it takes: cuDF for Apache Spark on Base, CDE and Cloudera AI

← [Overview and results](../README.md)

This is the high-level account of everything we had to change or set up to run cuDF for Apache
Spark (RAPIDS) on Cloudera: Private Cloud Base (Spark 3 on YARN), Cloudera Data Engineering (CDE)
on Private Cloud Data Services, and Cloudera AI (CAI). It also explains the one patch we make to
the RAPIDS jar, and why it is safe.

It lists steps, not commands. The commands and expected output are in the per-version guides, linked
from each section.

Internal technical prototype, not a supported configuration.

## The short version

| | Base (Spark 3 on YARN) | CDE | CAI |
|---|---|---|---|
| How the jar reaches the job | `--jars` on each job, or the installer's `rapids-spark3-submit` wrapper | A custom runtime image: CDE's own CPU image plus the jar | A custom runtime image: Cloudera's CUDA runtime plus the jar, both builds of it |
| Where Spark comes from | The cluster's parcel | The CDE runtime image | The session's Spark 3.5.4 runtime add-on |
| GPU scheduling | YARN GPU isolation, set up in Cloudera Manager | Kubernetes `nvidia.com/gpu`, plus a GPU quota and a GPU-enabled virtual cluster | Kubernetes, through the workbench's GPU nodes |
| Patch needed | Only where the cluster's Spark has the 8-argument constructor (7.3.2 tested) | Same: 7.3.2 tested | Picked at session start, from the add-on's Spark |
| Tested | 7.1.9 SP1, 7.3.1 SP3, 7.3.2 | 7.1.9 SP2, 7.3.1 SP3, 7.3.2 | Images built and pushed; not yet run in a CAI session |

None of the three needs a change to Cloudera's Spark.

## 1. What every platform needs

These apply wherever Spark runs.

**An NVIDIA driver that supports CUDA 12, and nothing else from NVIDIA.** The published jar,
`rapids-4-spark_2.12-<version>-cuda12.jar`, bundles cuDF (libcudf) and the CUDA runtime. There is no
CUDA toolkit to install, no CUDA base image, and no RAPIDS Python library that Spark needs.

**RAPIDS 26.10.0.** 26.02.0 works on CDE 7.3.2 and 7.1.9, but fails every DataSource V2 write
wherever an Iceberg older than 1.6 is loaded, which is the default on Base and on CDE 7.3.1.

**The same small block of settings on every job:**

| Setting | Why |
|---|---|
| `spark.plugins=com.nvidia.spark.SQLPlugin` | Turns RAPIDS on |
| `spark.rapids.shims-provider-override=com.nvidia.spark.rapids.shims.spark354.SparkShimServiceProvider` | RAPIDS picks its build for a Spark version from the version string. Cloudera's strings, such as `3.5.4.7.3.2.0-957`, aren't on its list, so without this the plugin refuses to load. This tells it to use its Apache Spark 3.5.4 build. |
| `spark.kryo.registrator=com.nvidia.spark.rapids.GpuKryoRegistrator` | Cloudera's Spark config selects the Kryo serializer, and RAPIDS refuses to run under Kryo without its registrator. Append it to any registrator already set. |
| `spark.rapids.sql.suppressPlanningFailure=true` | See Iceberg below |
| `spark.executor.resource.gpu.amount=1`, `spark.task.resource.gpu.amount=1/cores`, `spark.executor.resource.gpu.discoveryScript=<getGpusResources.sh>` | One GPU per executor, shared by its tasks. The discovery script is Apache Spark's own: `nvidia-smi` output as JSON. |
| Memory overhead and the pinned pool | The pinned pool and RAPIDS's host spill store live in the executor's overhead. Keep the overhead at least the pinned pool plus 3 GB. |

The full block, with sizing: [`docs/rapids-spark-conf.md`](rapids-spark-conf.md).

**Iceberg older than 1.6.** Base's Spark 3 config loads Iceberg into every session (1.3 on 7.1.9 CDS,
1.5.2 on 7.3.x), and so does a CDE 1.27 virtual cluster on 7.3.1. RAPIDS 26.10 supports Iceberg 1.6 and
later only. When it sees an older one, it fails any query that goes through Spark's DataSource V2 API,
including `writeTo(...)` and the `noop` sink, even with no Iceberg table involved. Parquet files and
Hive tables use the older V1 API and run on the GPU regardless. With
`suppressPlanningFailure=true`, the Iceberg parts of a query run on the CPU and the rest stays on the
GPU. The alternative is a copy of the Spark config with Iceberg removed, for RAPIDS jobs only.

**Check the final query plan, not the job status.** RAPIDS falls back to the CPU without failing the
job, so a job that succeeded says nothing about the GPU. Every test here reads the final (adaptive)
plan and counts `Gpu*` operators: `jobs/rapids_smoke_test.py`, `base/benchmark.sh`,
`jobs/rapids_benchmark.py`, the Iceberg checks, and `cai/smoke_test.py`.

**Find out whether your Spark needs the patch.** That depends on the Spark build, not on the Runtime
version or the version string (§5). [`scripts/check_spark_core.sh`](../scripts/check_spark_core.sh)
reads the `spark-core` jar from a local file, a CDE runtime image, a cluster host or a parcel URL,
and says whether the published jar links.

## 2. Private Cloud Base: Spark 3 on YARN

On Base there is no image. Each job ships the jar, and the work is in YARN's GPU setup and the job's
settings. [`install/rapids-install.sh`](../install/README.md) does steps 1 to 7 from a workstation, as a
Cloudera Manager Full Administrator with root ssh to the hosts. It has set up 7.3.1 SP3 end to end, with
GPU NodeManagers added next to CPU ones, and found nothing left to change on 7.1.9 SP1, set up by hand
before, where its checks passed.

Guides: [`README-719-base.md`](../README-719-base.md), [`README-731-base.md`](../README-731-base.md),
[`README-732-base.md`](../README-732-base.md).

1. **Prepare the GPU hosts.** Install the NVIDIA driver; NVIDIA's `.run` installer, with the open
   kernel modules, is the method tested. Boot every GPU NodeManager host with **cgroup v1**
   (`grubby --update-kernel=ALL --args="systemd.unified_cgroup_hierarchy=0"`, then reboot): RHEL 9
   defaults to cgroup v2, and YARN's GPU isolation doesn't support it. CPU-only NodeManagers can stay
   on cgroup v2 (tested on 7.3.1). Reboot one host at a time, decommissioning its NodeManager first.
2. **Turn on cgroups for YARN in Cloudera Manager.** On the YARN service, "Use CGroups for Resource
   Management" and "Always Use Linux Container Executor". On **every** NodeManager host, GPU or not,
   the host setting "Enable Cgroup-based Resource Management" (`rm_enabled`): Cloudera Manager won't
   restart YARN with cgroups on until every NodeManager host has it. That host setting needs Full
   Administrator, which is what blocks Data Hub ([`README-732-datahub.md`](../README-732-datahub.md)).
3. **Turn on GPUs for the GPU NodeManagers only.** Put them in their own NodeManager role config
   group, a copy of their current one, with "Enable GPU Usage" on, allowed devices `auto` and the
   detector `/usr/bin/nvidia-smi`. A separate group keeps GPU usage off the CPU NodeManagers. Give the
   NodeManagers enough memory and vcores, and raise the scheduler's maximum allocation, so one
   executor can use a whole node. Deploy the client configuration and restart YARN.
4. **Check that YARN sees the GPUs.** Each GPU NodeManager must report `yarn.io/gpu`
   (`base/check_cluster.sh`, or the ResourceManager's `/ws/v1/cluster/nodes`).
5. **Set up the gateway host and the user.** The gateway needs the Spark 3 gateway role and, for
   Hive and Iceberg tables, a Hive gateway role. The submitting user needs a Kerberos ticket and an
   HDFS home directory, `/user/<name>`, as for any Spark on YARN job.
6. **Get the jar, and patch it if the cluster's Spark needs it.** `base/plugin_load.sh` downloads the
   jar and the discovery script, and shows the plugin being refused without the shim override and
   loading with it. On an 8-argument Spark (7.3.2), `base/patch_rapids_jar.sh` patches the jar on
   the gateway (§5). The installer checks the jar's SHA-1, patches only where the constructor calls
   for it, and refuses Spark builds it hasn't been tested on.
7. **Submit with the jar and the settings.** Pass the jar with `--jars` (and `--driver-class-path`
   in client mode), plus the settings in §1. The installer installs `rapids-spark3-submit`, a wrapper
   that adds all of them and then the user's own flags, which win. It is a wrapper rather than a
   cluster-wide setting because `--properties-file` replaces `spark-defaults.conf` instead of adding
   to it, 7.3.x has no Spark 3 service to hold a safety valve, and a cluster-wide `spark.plugins`
   would put every job on RAPIDS.
8. **Check the final plan.** The installer's `verify` runs the smoke test through the wrapper.
   `base/benchmark.sh` runs five queries on the GPU and the CPU (4.2× to 4.5× faster on the
   GPU on 7.1.9 and 7.3.2, 2.8× to 3.1× on 7.3.1), and `base/iceberg_check.sh` checks Iceberg and Hive
   tables.

## 3. Private Cloud Data Services: CDE

On CDE the deliverable is a custom runtime image, registered once and selected per job.

Guides: [`README-732.md`](../README-732.md), [`README-719.md`](../README-719.md),
[`README-731.md`](../README-731.md).

1. **Meet CDE's own prerequisites.** These block every CDE job, GPU or not: the submitting user needs
   a DE resource role and a keytab they onboard themselves, and some deployments need a reverse-proxy
   SNI fix for HTTP 421 errors. See [`docs/cde-pvc-prerequisites.md`](cde-pvc-prerequisites.md).
2. **Check that Kubernetes sees the GPUs.** Each ECS GPU worker must advertise `nvidia.com/gpu`.
3. **Give the CDE service a GPU quota**: `cdp de update-service --gpu-requests <n>`.
4. **Create the virtual cluster with GPU acceleration, through the API.** Use
   `scripts/create_vc_gpu.py`, and check with `scripts/verify_gpu_vc.sh`. GPU acceleration can only be
   set when a virtual cluster is created, and one created in the CDE console always has it off
   (`gpuAccelerationEnabled: false`) without saying so.
5. **Build a custom runtime image.** CDE is meant to ship a GPU version of its Spark image, but on
   7.3.2 and 7.3.1 it couldn't be pulled from any registry we could reach
   ([`docs/gpu-image-availability.md`](gpu-image-availability.md)). Because the jar carries cuDF
   and CUDA, the custom image is just CDE's CPU runtime image plus the jar in `/opt/spark/jars` and
   the discovery script. Keep CDE's base image and its user (uid 1345), and build for `linux/amd64`.
   - `runtime/Dockerfile`, for an 8-argument Spark (7.3.2): a patcher stage recompiles the two
     classes inside the CDE image (§5), and only the patched jar goes into the final image.
   - `runtime/Dockerfile.719`, for a 7-argument Spark (7.1.9, and 7.3.1 with
     `--build-arg BASE` and `RAPIDS_VERSION=26.10.0`): the published jar, unmodified.

   Each Dockerfile checks the base image's constructor first, so the wrong one fails the build
   rather than the first GPU job.
6. **Register the image** with `cde resource create --type custom-runtime-image --image-engine spark3`,
   and point jobs at it.
7. **Run the smoke test** (`scripts/submit_rapids_smoke_test.sh`) and read the verdict in the
   driver's stdout. On 7.3.1, whose virtual clusters load Iceberg 1.5.2, also run
   `jobs/rapids_iceberg_check.py`. `jobs/rapids_benchmark.py` measured 2.5× over the CPU on 7.3.1.

Built images: `pauldefusco/cde-rapids-runtime-3.5.4:26.02.0-p2` (7.3.2, patched),
`:26.02.0-7.1.9` and `:26.10.0-7.3.1`.

## 4. Cloudera AI

On CAI the goal is a runtime that a session uses with no setup of its own: no `pip install`, no
download of the discovery script, no Ivy download of the jar. Guide: [`cai/README.md`](../cai/README.md).

1. **Start from Cloudera's own CUDA runtime**, not from scratch, so the editor, kernel, CUDA and CAI
   integration are Cloudera's. Three variants are built, all from 2026.08.3-b4 (CUDA 12.5.1, Ubuntu
   24.04): the PBJ Workbench on Python 3.12 and 3.11, and JupyterLab on Python 3.11.
2. **Leave Spark out.** Spark and pyspark come from the Spark 3.5.4 runtime add-on chosen when the
   session starts. The image's Python has no pyspark, and the build fails if one gets pulled in,
   because it would shadow the add-on's.
3. **Carry both jars.** CAI's add-ons are Cloudera Spark builds too, and whether a build has the
   8-argument constructor can't be told from its version. So the image has the published jar
   (`/opt/cudf-spark/jars/ctor7/`) and the patched one (`ctor8/`), plus the discovery script and a
   manifest of the jars' SHA-1s and the Spark builds measured so far. The patched jar is built during
   the image build by running `base/patch_rapids_jar.sh` inside a CDE 7.3.2 runtime image, which has
   the JDK, the Scala compiler and the `spark-core` to compile against.
4. **Pick the jar at session start.** The `cudf_spark` helper reads the constructor in the add-on's
   `$SPARK_HOME/jars/spark-core_*.jar`, picks the matching jar, and returns a `SparkSession.Builder`
   with the §1 settings and the jar on the driver's and executors' class paths. Nothing turns RAPIDS
   on for a session by itself. `python -m cudf_spark` prints what it detected.
5. **Add NVIDIA's qualification and profiling tools.** `spark-rapids-user-tools` goes in a venv of
   its own, `/opt/cudf-spark/tools`, because it pins its own pyspark and pandas. It needs Python 3.10
   to 3.12, and gets a JRE 17 that only its wrapper uses: the JRE's links are removed from `PATH`, so
   it never shadows the add-on's Java. The command is `spark_rapids`.
6. **Change only the edition and description labels**, so the runtime shows up as a new edition
   ("RAPIDS Spark GPU") of its base's runtime.
7. **Register it** in Site Administration → Runtime Catalog, then start a session with that edition,
   a Spark 3.5.4 add-on and a GPU, and run `cai/smoke_test.py`.

Built images, public on Docker Hub: `pauldefusco/cudf-spark-cai:26.10.0` (Workbench, Python 3.12),
`:26.10.0-py311` (Workbench, Python 3.11) and `:26.10.0-jupyterlab-py311` (JupyterLab, Python 3.11).
They are 12.8 to 13.5 GB, most of it the base runtime.

Still open in CAI: Enable Spark is grayed out for the Python 3.12 image, and only for it. The Python
3.11 builds test whether that is the Python version. The constructor of CAI's Spark add-on, and
whether executors run the session's image, haven't been checked yet.

One build lesson: file modes are set in `COPY --chmod`, not by a later `chmod -R`. A mode change in
a later layer copies every file it touches, which for the two jars and the tools venv added 4 GB.

## 5. The patch

### What breaks

On some Cloudera Spark builds, every GPU query fails at its first action:

```
java.lang.NoSuchMethodError: 'void org.apache.spark.rdd.MapPartitionsRDD.<init>(
    org.apache.spark.rdd.RDD, scala.Function3, boolean, boolean, boolean,
    scala.reflect.ClassTag, scala.reflect.ClassTag)'
  at org.apache.spark.rapids.LocationPreservingMapPartitionsRDD.<init>(…)
```

`MapPartitionsRDD` is an internal Spark class. Apache Spark's constructor has five parameters, three
of them `Boolean`s with defaults, plus two implicit `ClassTag`s: seven arguments in bytecode.
Cloudera's build adds one more defaulted parameter, `isDeterministic: Option[Boolean]`, so its
constructor takes eight. There is no seven-argument overload. RAPIDS was compiled against Apache
Spark, so its bytecode calls the seven-argument constructor, which doesn't exist.

Builds with the eighth parameter: Runtime 7.3.2's Spark on CDE 1.26 (`3.5.4.1.26.732.0-45`) and on
Base (`3.5.4.7.3.2.0-957`), and the Spark 3.3.2 in the 7.1.9 CDH parcel. Builds without it: the
Spark 3.5.4 builds of 7.1.9 (CDE and CDS) and of 7.3.1 (CDE and Base). The version string is 3.5.4
for both kinds, which is why you check the jar (§1).

### Why recompiling is enough

Because the new parameter has a default, the change is **source-compatible but not
binary-compatible**:

- In Scala source, a call that passes the first five arguments is valid against either constructor.
  The compiler fills in `isDeterministic` from its default.
- In bytecode, a call site records the full constructor descriptor. A class compiled against Apache
  Spark calls the seven-argument one, and fails at link time on Cloudera's.

So NVIDIA's own source, compiled again, unchanged, against the cluster's `spark-core`, produces the
eight-argument call by itself. No RAPIDS logic changes: the same classes are retargeted at the Spark
that is actually there.

### Which classes

A byte scan of the jar's 17,833 class files for the seven-argument descriptor found two classes (one
copy per Spark version the jar supports), plus one synthetic companion:

- `org.apache.spark.rapids.LocationPreservingMapPartitionsRDD`: a `MapPartitionsRDD` subclass whose
  body is its constructor and a `getPreferredLocations` override.
- `org.apache.spark.sql.rapids.execution.GpuColumnToRowMapPartitionsRDD`: a `MapPartitionsRDD`
  subclass whose body is its constructor.

Both are short enough to read in full ([`runtime/patch/`](../runtime/patch/)). The first is
byte-identical to NVIDIA's file; the second is the class extracted verbatim from the file that
contains it, with only the imports narrowed.

### How it's done

1. Compile the two sources with the Scala compiler (2.12.19) that ships with Cloudera's Spark, against
   that Spark's own jars. The CDE runtime image and the Base parcel both carry the compiler, so no
   outside toolchain is involved.
2. Target Java 8 (`-target:jvm-1.8`). Every other class in the jar is class-file version 52, and
   mixing in newer ones would cause a second linkage problem.
3. Assert with `javap -c` that both classes now call
   `MapPartitionsRDD."<init>":(…ZZZLscala/Option;…)`. If a later Spark build drops the parameter,
   the compiler would quietly emit the seven-argument call again, and the patch would do nothing. The
   assert fails the build instead.
4. Write the two classes into the jar's `spark354/` directory, which a 3.5.4 session loads from.
   Read them back out of the jar and repeat the assert.
5. Leave their `$` companion classes in `spark-shared/` exactly as published. They don't call
   `MapPartitionsRDD`, and the recompiled classes keep their own constructors, so the published
   companions still link.

`base/patch_rapids_jar.sh`, used on Base and in the CAI build, does more: it fetches the two sources
from NVIDIA's repository at the tag of the jar being patched (tested with `v26.10.0`), asserts that
each class's own constructor and class-file version are unchanged, and compares CRCs to confirm that
only the two `spark354/` entries differ from NVIDIA's jar. The CDE `runtime/Dockerfile` uses the
`v26.02.0` copies in `runtime/patch/`.

Where it runs:

| Platform | Where | Result |
|---|---|---|
| CDE | The patcher stage of `runtime/Dockerfile`, inside the CDE 1.26 runtime image | The image holds only the patched jar |
| Base | `base/patch_rapids_jar.sh` on the gateway, run by the installer's `gateway` phase when the constructor calls for it | `/opt/rapids/<ver>/jars/patched/` |
| CAI | `base/patch_rapids_jar.sh` inside a CDE 7.3.2 image, during `cai/build.sh` | The image holds both jars; the helper picks one per session |

### The one mistake we made

The first CDE image, `26.02.0-p1`, also replaced the `spark-shared/` companion
`GpuColumnToRowMapPartitionsRDD$` with the one compiled from the extracted source. That companion
lacks `mapPartitions(...)`, which RAPIDS calls only when it exports a ColumnarRdd (XGBoost and
similar). The smoke test and benchmark never took that path, so they passed, but that path failed
with `NoSuchMethodError`. `26.02.0-p2` leaves the companions alone; its companions have the same
CRCs as NVIDIA's. Every patch path now asserts the companion still has `mapPartitions(...)`, or
that only the two `spark354/` entries changed.

### How far it goes

- **It fixes one linkage error.** A scan of every Spark method and class the jar refers to, against
  7.3.2 Base's Spark, found nothing else broken on a default code path
  ([`docs/linkage-scan.md`](linkage-scan.md)). If another one appears, the fix follows the same
  loop: read the `NoSuchMethodError`, `javap` the Spark class, recompile the RAPIDS source that
  calls it.
- **The patched jar is not NVIDIA's artifact**, although it keeps NVIDIA's filename so existing
  class-path settings stay valid. Don't redistribute it as NVIDIA's.
- **The proper fix is a RAPIDS jar built against Cloudera's Spark**, which is what CDE's GPU runtime
  image is meant to contain. If that image becomes available, use it instead.

Full explanation and provenance: [`runtime/README-patch.md`](../runtime/README-patch.md). The evidence for
which builds have the extra parameter: [`docs/oss-rapids-vs-cloudera-spark.md`](oss-rapids-vs-cloudera-spark.md).
