# Query management properties

## `query.client.timeout`

- **Type:** {ref}`prop-type-duration`
- **Default value:** `5m`

Configures how long the cluster runs without contact from the client
application, such as the CLI, before it abandons and cancels its work.

## `query.execution-policy`

- **Type:** {ref}`prop-type-string`
- **Default value:** `phased`
- **Session property:** `execution_policy`

Configures the algorithm to organize the processing of all the
stages of a query. You can use the following execution policies:

- `phased` schedules stages in a sequence to avoid blockages because of
  inter-stage dependencies. This policy maximizes cluster resource utilization
  and provides the lowest query wall time.
- `all-at-once` schedules all the stages of a query at one time. As a
  result, cluster resource utilization is initially high, but inter-stage
  dependencies typically prevent full processing and cause longer queue times
  which increases the query wall time overall.

## `query.determine-partition-count-for-write-enabled`

- **Type:** {ref}`prop-type-boolean`
- **Default value:** `false`
- **Session property:** `determine_partition_count_for_write_enabled`

Enables determining the number of partitions based on amount of data read and processed by the
query for write queries.

## `query.max-hash-partition-count`

- **Type:** {ref}`prop-type-integer`
- **Default value:** `100`
- **Session property:** `max_hash_partition_count`

The maximum number of partitions to use for processing distributed operations, such as
joins, aggregations, partitioned window functions and others.

## `query.min-hash-partition-count`

- **Type:** {ref}`prop-type-integer`
- **Default value:** `4`
- **Session property:** `min_hash_partition_count`

The minimum number of partitions to use for processing distributed operations, such as
joins, aggregations, partitioned window functions and others.

## `query.min-hash-partition-count-for-write`

- **Type:** {ref}`prop-type-integer`
- **Default value:** `50`
- **Session property:** `min_hash_partition_count_for_write`

The minimum number of partitions to use for processing distributed operations in write queries,
such as joins, aggregations, partitioned window functions and others.

## `query.max-writer-task-count`

- **Type:** {ref}`prop-type-integer`
- **Default value:** `100`
- **Session property:** `max_writer_task_count`

The maximum number of tasks that will take part in writing data during
`INSERT`, `CREATE TABLE AS SELECT` and `EXECUTE` queries.
The limit is only applicable when `redistribute-writes` or `scale-writers` is enabled.

## `query.low-memory-killer.policy`

- **Type:** {ref}`prop-type-string`
- **Default value:** `total-reservation-on-blocked-nodes`

Configures the behavior to handle killing running queries in the event of low
memory availability. Supports the following values:

- `none` - Do not kill any queries in the event of low memory.
- `total-reservation` - Kill the query currently using the most total memory.
- `total-reservation-on-blocked-nodes` - Kill the query currently using the
  most memory specifically on nodes that are now out of memory.

:::{note}
Only applies for queries with task level retries disabled (`retry-policy` set to `NONE` or `QUERY`)
:::

## `task.low-memory-killer.policy`

- **Type:** {ref}`prop-type-string`
- **Default value:** `total-reservation-on-blocked-nodes`

Configures the behavior to handle killing running tasks in the event of low
memory availability. Supports the following values:

- `none` - Do not kill any tasks in the event of low memory.
- `total-reservation-on-blocked-nodes` - Kill the tasks that are part of the queries
  which have task retries enabled and are currently using the most memory specifically
  on nodes that are now out of memory.
- `least-waste` - Kill the tasks that are part of the queries
  which have task retries enabled and use significant amount of memory on nodes
  which are now out of memory. This policy avoids killing tasks which are already
  executing for a long time, so significant amount of work is not wasted.

:::{note}
Only applies for queries with task level retries enabled (`retry-policy=TASK`)
:::

## `query.max-execution-time`

- **Type:** {ref}`prop-type-duration`
- **Default value:** `100d`
- **Session property:** `query_max_execution_time`

The maximum allowed time for a query to be actively executing on the
cluster, before it is terminated. Compared to the run time below, execution
time does not include analysis, query planning or wait times in a queue.

## `query.max-length`

- **Type:** {ref}`prop-type-integer`
- **Default value:** `1,000,000`
- **Maximum value:** `1,000,000,000`

The maximum number of characters allowed for the SQL query text. Longer queries
are not processed, and terminated with error `QUERY_TEXT_TOO_LARGE`.

## `query.max-planning-time`

- **Type:** {ref}`prop-type-duration`
- **Default value:** `10m`
- **Session property:** `query_max_planning_time`

The maximum allowed time for a query to be actively planning the execution.
After this period the coordinator will make its best effort to stop the
query. Note that some operations in planning phase are not easily cancellable
and may not terminate immediately.

## `query.max-initial-plan-nodes`

- **Type:** {ref}`prop-type-integer`
- **Default value:** `100000`
- **Minimum value:** `1`
- **Session property:** `query_max_initial_plan_nodes`

The maximum number of nodes in the query plan before it is optimized. Every
reference to a view or a `WITH` query is expanded into a separate copy of its
plan, so a query that references the same views many times, directly or
through nested views, can produce a plan that grows exponentially and exhausts
coordinator memory. A query exceeding this limit fails with
`QUERY_PLAN_TOO_LARGE`.

## `query.max-run-time`

- **Type:** {ref}`prop-type-duration`
- **Default value:** `100d`
- **Session property:** `query_max_run_time`

The maximum allowed time for a query to be processed on the cluster, before
it is terminated. The time includes time for analysis and planning, but also
time spent in a queue waiting, so essentially this is the time allowed for a
query to exist since creation.

## `query.max-scan-physical-bytes`

- **Type:** {ref}`prop-type-data-size`
- **Session property:** `query_max_scan_physical_bytes`

The maximum number of bytes that can be scanned by a query during its execution.
When this limit is reached, query processing is terminated to prevent excessive
resource usage.

## `query.max-write-physical-size`

- **Type:** {ref}`prop-type-data-size`
- **Session property:** `query_max_write_physical_size`

The maximum physical size of data that can be written by a query during its execution.
When this limit is reached, query processing is terminated to prevent excessive
resource usage.

## `query.max-output-data-size`

- **Type:** {ref}`prop-type-data-size`

The maximum size of the output data that a query can produce during its execution.
When this limit is exceeded, query processing is terminated. This limit protects
against queries that return excessively large result sets to the client.

## `query.max-stage-count`

- **Type:** {ref}`prop-type-integer`
- **Default value:** `150`
- **Minimum value:** `1`

The maximum number of stages allowed to be generated per query. If a query
generates more stages than this it will get killed with error
`QUERY_HAS_TOO_MANY_STAGES`.

:::{warning}
Setting this to a high value can cause queries with a large number of
stages to introduce instability in the cluster causing unrelated queries
to get killed with `REMOTE_TASK_ERROR` and the message
`Max requests queued per destination exceeded for HttpDestination ...`
:::

## `query.max-state-machine-callback-threads`

- **Type:** {ref}`prop-type-integer`
- **Default value:** `1`
- **Minimum value:** `1`

Limits how many threads can process query and stage state change callbacks
concurrently for a single query. By default, a query's callbacks run one at a
time.

## `query.max-history`

- **Type:** {ref}`prop-type-integer`
- **Default value:** `100`

The maximum number of queries to keep in the query history to provide statistics
and other information, and make the data available in the
[](/admin/web-interface). If this amount is reached, queries are removed based
on age.

To store query events and therefore information about more queries in an
external system you must use [an event listener](admin-event-listeners).

## `query.min-expire-age`

- **Type:** {ref}`prop-type-duration`
- **Default value:** `15m`

The minimal age of a query in the history before it is expired. An expired query
is removed from the query history buffer and no longer available in the
[](/admin/web-interface).

To store query events and therefore information about more queries in an
external system you must use [an event listener](admin-event-listeners).

## `query.progress-estimator.enabled`

- **Type:** {ref}`prop-type-boolean`
- **Default value:** `false`

Estimates the progress and the remaining time of running queries. The
coordinator compares the expected amount of work of each stage, which comes from
the table statistics and the query plan, with the rows that the stage has
processed and the CPU time that it has used. The remaining time is a range that
is intended to contain the actual value with a confidence of 95%, and is wider
when the statistics are missing or wrong. It is omitted until the query has made
some progress, while it is too wide to be useful, and when the query makes no
progress.

The actual time is outside of the range more often when a query spills and when
the cluster gets busy, because nothing announces that in advance. Flags tell
when a query is queued, spills, is planned again, or is retried. Except for
queued queries, the progress can go back when that happens.

The [CLI](/client/cli) shows the estimate while a query runs.

## `query.remote-task.enable-adaptive-request-size`

- **Type:** {ref}`prop-type-boolean`
- **Default value:** `true`
- **Session property:** `remote_task_adaptive_update_request_size_enabled`

Enables dynamically splitting up server requests sent by tasks, which can
prevent out-of-memory errors for large schemas. The default settings are
optimized for typical usage and should only be modified by advanced users
working with extremely large tables.

## `query.remote-task.guaranteed-splits-per-task`

- **Type:** {ref}`prop-type-integer`
- **Default value:** `3`
- **Session property:** `remote_task_guaranteed_splits_per_request`

The minimum number of splits that should be assigned to each remote task to
ensure that each task has a minimum amount of work to perform. Requires
`query.remote-task.enable-adaptive-request-size` to be enabled.

## `query.remote-task.max-error-duration`

- **Type:** {ref}`prop-type-duration`
- **Default value:** `1m`

Timeout value for remote tasks that fail to communicate with the coordinator. If
the coordinator is unable to receive updates from a remote task before this
value is reached, the coordinator treats the task as failed.

## `query.remote-task.max-request-size`

- **Type:** {ref}`prop-type-data-size`
- **Default value:** `8MB`
- **Session property:** `remote_task_max_request_size`

The maximum size of a single request made by a remote task. Requires
`query.remote-task.enable-adaptive-request-size` to be enabled.

## `query.remote-task.request-size-headroom`

- **Type:** {ref}`prop-type-data-size`
- **Default value:** `2MB`
- **Session property:** `remote_task_request_size_headroom`

Determines the amount of headroom that should be allocated beyond the size of
the request data. Requires `query.remote-task.enable-adaptive-request-size` to
be enabled.

## `query.info-url-template`

- **Type:** {ref}`prop-type-string`
- **Default value:** `(URL of the query info page on the coordinator)`

Configure redirection of clients to an alternative location for query
information. The URL must contain a query id placeholder `${QUERY_ID}`.

For example `https://example.com/query/${QUERY_ID}`.

The `${QUERY_ID}` gets replaced with the actual query's id.

## `retry-policy`

- **Type:** {ref}`prop-type-string`
- **Default value:** `NONE`

The {ref}`retry policy <fte-retry-policy>` to use for
{doc}`/admin/fault-tolerant-execution`. Supports the following values:

- `NONE` - Disable fault-tolerant execution.
- `TASK` - Retry individual tasks within a query in the event of failure.
  Requires configuration of an {ref}`exchange manager <fte-exchange-manager>`.
- `QUERY` - Retry the whole query in the event of failure.
