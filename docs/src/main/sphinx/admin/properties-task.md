# Task properties

## `task.concurrency`

- **Type:** {ref}`prop-type-integer`
- **Restrictions:** Must be a power of two
- **Default value:** The number of physical CPUs of the node, with a minimum
  value of 2 and a maximum of 32. Defaults to 8 in
  [](/admin/fault-tolerant-execution) mode.
- **Session property:** `task_concurrency`

Default local concurrency for parallel operators, such as joins and aggregations.
This value should be adjusted up or down based on the query concurrency and worker
resource utilization. Lower values are better for clusters that run many queries
concurrently, because the cluster is already utilized by all the running
queries, so adding more concurrency results in slow-downs due to context
switching and other overhead. Higher values are better for clusters that only run
one or a few queries at a time.

## `task.http-response-threads`

- **Type:** {ref}`prop-type-integer`
- **Minimum value:** `1`
- **Default value:** `100`

Maximum number of threads that may be created to handle HTTP responses. Threads are
created on demand and are cleaned up when idle, thus there is no overhead to a large
value, if the number of requests to be handled is small. More threads may be helpful
on clusters with a high number of concurrent queries, or on clusters with hundreds
or thousands of workers.

## `task.http-timeout-threads`

- **Type:** {ref}`prop-type-integer`
- **Minimum value:** `1`
- **Default value:** `3`

Number of threads used to handle timeouts when generating HTTP responses. This value
should be increased if all the threads are frequently in use. This can be monitored
via the `trino.server:name=AsyncHttpExecutionMBean:TimeoutExecutor`
JMX object. If `ActiveCount` is always the same as `PoolSize`, increase the
number of threads.

## `task.idle-leaf-split-admission.enabled`

- **Type:** {ref}`prop-type-boolean`
- **Default value:** `true`

Start leaf splits above `task.min-drivers` while worker threads are idle because
running leaf splits wait on reading data. The memory used by running leaf splits
limits how many extra splits start. Set to `false` to start leaf splits only up to
`task.min-drivers` and `task.min-drivers-per-task`. This can lower peak memory
usage, but worker threads can then sit idle while splits wait on data.

## `task.info-update-interval`

- **Type:** {ref}`prop-type-duration`
- **Minimum value:** `1ms`
- **Maximum value:** `10s`
- **Default value:** `3s`

Controls staleness of task information, which is used in scheduling. Larger values
can reduce coordinator CPU load, but may result in suboptimal split scheduling.

## `task.max-drivers-per-task`

- **Type:** {ref}`prop-type-integer`
- **Minimum value:** `1`
- **Default Value:** `2147483647`

Controls the maximum number of drivers a task runs concurrently. Setting this value
reduces the likelihood that a task uses too many drivers and can improve concurrent query
performance. This can lead to resource waste if it runs too few concurrent queries.

## `task.max-partial-aggregation-memory`

- **Type:** {ref}`prop-type-data-size`
- **Default value:** `16MB`

Maximum size of partial aggregation results for distributed aggregations. Increasing this
value can result in less network transfer and lower CPU utilization, by allowing more
groups to be kept locally before being flushed, at the cost of additional memory usage.

## `task.max-worker-threads`

- **Type:** {ref}`prop-type-integer`
- **Default value:** (Node CPUs * 2)

Sets the number of threads used by workers to process splits. Increasing this number
can improve throughput, if worker CPU utilization is low and all the threads are in use,
but it causes increased heap space usage. Setting the value too high may cause a drop
in performance due to a context switching. The number of active threads is available
via the `RunningSplits` property of the
`trino.execution.executor:name=TaskExecutor.RunningSplits` JMX object.

## `task.min-drivers`

- **Type:** {ref}`prop-type-integer`
- **Default value:** (`task.max-worker-threads` * 2)

The minimum number of running leaf splits on a worker. Each leaf task is guaranteed
at least `3` running splits, even above this value. Non-leaf tasks are also
guaranteed to run in order to prevent deadlocks. While worker threads are idle
because running leaf splits wait on reading data, the worker starts more leaf splits
above this value as memory allows. See `task.idle-leaf-split-admission.enabled`.
A lower value may improve responsiveness for new tasks. A higher value keeps more
leaf splits running while worker threads are busy, but uses additional memory.

## `task.min-drivers-per-task`

- **Type:** {ref}`prop-type-integer`
- **Minimum value:** `1`
- **Default Value:** `3`

The minimum number of drivers guaranteed to run concurrently for a single task given
the task has remaining splits to process.

## `task.scale-writers.enabled`

- **Description:** see details at {ref}`prop-task-scale-writers`

(prop-task-min-writer-count)=
## `task.min-writer-count`

- **Type:** {ref}`prop-type-integer`
- **Default value:** `1`
- **Session property:** `task_min_writer_count`

The number of concurrent writer threads per worker per query when
{ref}`preferred partitioning <preferred-write-partitioning>` and
{ref}`task writer scaling <prop-task-scale-writers>` are not used. Increasing this value may
increase write speed, especially when a query is not I/O bound and can take advantage of
additional CPU for parallel writes.

Some connectors can be bottlenecked on the CPU when writing due to compression or other factors.
Setting this too high may cause the cluster to become overloaded due to excessive resource
utilization. Especially when the engine is inserting into a partitioned table without using
{ref}`preferred partitioning <preferred-write-partitioning>`. In such case, each writer thread
could write to all partitions. This can lead to out of memory error since writing to a partition
allocates a certain amount of memory for buffering.

(prop-task-max-writer-count)=
## `task.max-writer-count`

- **Type:** {ref}`prop-type-integer`
- **Restrictions:** Must be a power of two
- **Default value:** Twice the number of physical CPUs of the node, with a minimum value of 2 and a maximum of 64
- **Session property:** `task_max_writer_count`

The number of concurrent writer threads per worker per query when either
{ref}`task writer scaling <prop-task-scale-writers>` or
{ref}`preferred partitioning <preferred-write-partitioning>` is used. Increasing this value may
increase write speed, especially when a query is not I/O bound and can take advantage of additional
CPU for parallel writes. Some connectors can be bottlenecked on CPU when writing due to compression
or other factors. Setting this too high may cause the cluster to become overloaded due to excessive
resource utilization.

## `task.interrupt-stuck-split-tasks-enabled`

- **Type:** {ref}`prop-type-boolean`
- **Default value:** `true`

Enables periodic worker detection of long-running split processing calls at the
`task.interrupt-stuck-split-tasks-detection-interval` cadence:

- Logs a warning with the thread call stack once a processing call exceeds
  `task.interrupt-stuck-split-tasks-warning-threshold`.
- Fails running tasks whose processing call exceeds
  `task.interrupt-stuck-split-tasks-timeout` while stuck in the third-party
  Joni regular expression library.
- Re-interrupts active splits of already-terminating tasks (such as cancelled or
  failed tasks) once a processing call exceeds the smaller of
  `task.termination-timeout` and `task.interrupt-stuck-split-tasks-timeout`,
  regardless of what code is on the stack.

## `task.interrupt-stuck-split-tasks-warning-threshold`

- **Type:** {ref}`prop-type-duration`
- **Minimum value:** `1m`
- **Default value:** `10m`

Log long-running split call stacks in the server log, expose them at the
`/v1/maxActiveSplits` endpoint, and count them in JMX metrics once a continuous
split processing call exceeds this threshold.

## `task.interrupt-stuck-split-tasks-timeout`

- **Type:** {ref}`prop-type-duration`
- **Minimum value:** `3m`
- **Default value:** `15m`

The length of time Trino waits for a blocked split processing thread before failing the
task. Failing running tasks only applies to threads that are blocked by the third-party
Joni regular expression library; splits of already-terminating tasks are re-interrupted
regardless of stack trace.

## `task.interrupt-stuck-split-tasks-detection-interval`

- **Type:** {ref}`prop-type-duration`
- **Minimum value:** `1m`
- **Default value:** `2m`

The interval at which Trino checks active splits against
`task.interrupt-stuck-split-tasks-warning-threshold`, `task.termination-timeout`,
and `task.interrupt-stuck-split-tasks-timeout`.

## `task.termination-timeout`

- **Type:** {ref}`prop-type-duration`
- **Minimum value:** `1ms`
- **Default value:** `5m`

Maximum duration the coordinator waits for a remote task to finish terminating
before marking it failed locally. When `task.interrupt-stuck-split-tasks-enabled`
is `true`, workers also re-interrupt active splits of already-terminating tasks
once a single processing call exceeds the smaller of `task.termination-timeout`
and `task.interrupt-stuck-split-tasks-timeout`.

## `task.storage-read-slot-lending.max-size`

- **Type:** {ref}`prop-type-data-size`
- **Default value:** (Node CPUs * 8MB)

A split that waits for a read from remote storage lends its worker thread slot to
another split while the reads in flight on the worker are together no larger than
this size, other splits leave processors idle, and no scan of the same query waits
for its output to be consumed. Workers then read many small column chunks at the
same time, and scans of large column chunks do not use more memory. At most 256
splits, or eight for each CPU if that is fewer, run or read at the same time this
way. Increase the value for nodes with a fast network that queries reading from
storage do not fill. Set to `0B` to keep the slot during every read.

Only applies to queries that run on the experimental V2 execution engine.
