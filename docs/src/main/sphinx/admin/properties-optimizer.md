# Optimizer properties

## `optimizer.function-preimages-enabled`

- **Type:** {ref}`prop-type-boolean`
- **Default value:** `true`
- **Session property:** `function_preimages_enabled`

Use function preimages to translate predicates and dynamic filters on functions and casts of a column,
such as `year(date_column) = 2025`, into ranges on the column itself. Set to `false` to use the previous
implementation.

## `optimizer.dictionary-aggregation`

- **Type:** {ref}`prop-type-boolean`
- **Default value:** `false`
- **Session property:** `dictionary_aggregation`

Enables optimization for aggregations on dictionaries.

## `optimizer.optimize-metadata-queries`

- **Type:** {ref}`prop-type-boolean`
- **Default value:** `false`
- **Session property:** `optimize_metadata_queries`

Enable optimization of some aggregations by using values that are stored as metadata.
This allows Trino to execute some simple queries in constant time. Currently, this
optimization applies to `max`, `min` and `approx_distinct` of partition
keys and other aggregation insensitive to the cardinality of the input,including
`DISTINCT` aggregates. Using this may speed up some queries significantly.

The main drawback is that it can produce incorrect results, if the connector returns
partition keys for partitions that have no rows. In particular, the Hive connector
can return empty partitions, if they were created by other systems. Trino cannot
create them.

## `optimizer.distinct-aggregations-strategy`

- **Type:** {ref}`prop-type-string`
- **Allowed values:** `AUTOMATIC`, `MARK_DISTINCT`, `SINGLE_STEP`, `PRE_AGGREGATE`, `SPLIT_TO_SUBQUERIES`
- **Default value:** `AUTOMATIC`
- **Session property:** `distinct_aggregations_strategy`

The strategy to use for multiple distinct aggregations, for a mix of distinct and non-distinct
aggregations, and for global distinct aggregations with a filter.
- `SINGLE_STEP` Computes distinct aggregations in single-step without any pre-aggregations.
This strategy will perform poorly if the number of distinct grouping keys is small.
- `MARK_DISTINCT` uses `MarkDistinct` for multiple distinct aggregations or for mix of distinct and non-distinct aggregations.
- `PRE_AGGREGATE` Computes distinct aggregations, and non-distinct aggregations mixed with them, using a combination of aggregation and pre-aggregation steps.
This includes global distinct aggregations with a filter.
- `SPLIT_TO_SUBQUERIES` Splits the aggregation input to independent sub-queries, where each subquery computes single distinct aggregation thus improving parallelism
- `AUTOMATIC` chooses the strategy automatically.

Single-step strategy is preferred. However, for cases with limited concurrency due to
a small number of distinct grouping keys, it will choose an alternative strategy
based on input data statistics.

## `optimizer.fuse-global-aggregations.enabled`

- **Type:** {ref}`prop-type-boolean`
- **Default value:** `true`
- **Session property:** `fuse_global_aggregations_enabled`

Compute several global aggregations over the same table with a single scan of the
table. This speeds up queries such as reports made of scalar subqueries, which
otherwise read the table once for each aggregation. The scans stay separate when a
single scan would read more data.

Aggregations over the same inner join are also computed together, when at most one
of the joined tables has a different filter for each aggregation. In this case, a
table can be read more than by the separate joins, but at most once in full. This
applies to the table with the different filters, and to a table that is sorted, but
not partitioned, by the join key. It also applies to a partitioned table that is
smaller than the combined rows that it is joined to. Such a table can become the
build side of the join, which does not receive a dynamic filter.

## `optimizer.push-aggregation-through-outer-join`

- **Type:** {ref}`prop-type-boolean`
- **Default value:** `true`
- **Session property:** `push_aggregation_through_outer_join`

When an aggregation is above an outer join and all columns from the outer side of the join
are in the grouping clause, the aggregation is pushed below the outer join. This optimization
is particularly useful for correlated scalar subqueries, which get rewritten to an aggregation
over an outer join. For example:

```
SELECT * FROM item i
    WHERE i.i_current_price > (
        SELECT AVG(j.i_current_price) FROM item j
            WHERE i.i_category = j.i_category);
```

Enabling this optimization can substantially speed up queries by reducing the
amount of data that needs to be processed by the join. However, it may slow down
some queries that have very selective joins.

## `optimizer.push-table-write-through-union`

- **Type:** {ref}`prop-type-boolean`
- **Default value:** `true`
- **Session property:** `push_table_write_through_union`

Parallelize writes when using `UNION ALL` in queries that write data. This improves the
speed of writing output tables in `UNION ALL` queries, because these writes do not require
additional synchronization when collecting results. Enabling this optimization can improve
`UNION ALL` speed, when write speed is not yet saturated. However, it may slow down queries
in an already heavily loaded system.

## `optimizer.push-filter-into-values-max-row-count`

- **Type:** {ref}`prop-type-integer`
- **Default value:** `100`
- **Minimum value:** `0`
- **Session property:** `push_filter_into_values_max_row_count`
 
The number of rows in [](/sql/values) below which the planner evaluates a filter
on top of `VALUES` to optimize the query plan.

## `optimizer.evaluate-unnest-over-values-max-row-count`

- **Type:** {ref}`prop-type-integer`
- **Default value:** `100`
- **Minimum value:** `0`
- **Session property:** `evaluate_unnest_over_values_max_row_count`

The maximum number of rows the planner produces when it replaces `UNNEST` of
constant arrays and maps over [](/sql/values) with `VALUES` to optimize the
query plan. The planner also keeps `UNNEST` when the values of the other columns,
repeated in each of these rows, exceed 1MB in total.

## `optimizer.join-reordering-strategy`

- **Type:** {ref}`prop-type-string`
- **Allowed values:** `AUTOMATIC`, `ELIMINATE_CROSS_JOINS`, `NONE`
- **Default value:** `AUTOMATIC`
- **Session property:** `join_reordering_strategy`

The join reordering strategy to use.  `NONE` maintains the order the tables are listed in the
query.  `ELIMINATE_CROSS_JOINS` reorders joins to eliminate cross joins, where possible, and
otherwise maintains the original query order. When reordering joins, it also strives to maintain the
original table order as much as possible. `AUTOMATIC` enumerates possible orders, and uses
statistics-based cost estimation to determine the least cost order. If stats are not available, or if
for any reason a cost could not be computed, the `ELIMINATE_CROSS_JOINS` strategy is used.

## `optimizer.max-reordered-joins`

- **Type:** {ref}`prop-type-integer`
- **Default value:** `8`
- **Minimum value:** `2`
- **Maximum value:** `62`
- **Session property:** `max_reordered_joins`

When optimizer.join-reordering-strategy is set to cost-based, this property determines
the maximum number of joins that can be reordered at once.

:::{warning}
The number of possible join orders scales factorially with the number of
relations, so increasing this value can cause serious performance issues.
:::

## `optimizer.optimize-duplicate-insensitive-joins`

- **Type:** {ref}`prop-type-boolean`
- **Default value:** `true`
- **Session property:** `optimize_duplicate_insensitive_joins`

Reduces number of rows produced by joins when optimizer detects that duplicated
join output rows can be skipped.

## `optimizer.use-exact-partitioning`

- **Type:** {ref}`prop-type-boolean`
- **Default value:** `false`
- **Session property:** `use_exact_partitioning` 

Re-partition data unless the partitioning of the upstream
{ref}`stage <trino-concept-stage>` exactly matches what the downstream stage
expects.

## `optimizer.use-table-scan-node-partitioning`

- **Type:** {ref}`prop-type-boolean`
- **Default value:** `true`
- **Session property:** `use_table_scan_node_partitioning`

Use connector provided table node partitioning when reading tables.
For example, table node partitioning corresponds to Hive table buckets.
When set to `true` and minimal partition to task ratio is matched or exceeded,
each table partition is read by a separate worker. The minimal ratio is defined in
`optimizer.table-scan-node-partitioning-min-bucket-to-task-ratio`.

Partition reader assignments are distributed across workers for
parallel processing. Use of table scan node partitioning can improve
query performance by reducing query complexity. For example,
cluster wide data reshuffling might not be needed when processing an aggregation query.
However, query parallelism might be reduced when partition count is
low compared to number of workers.

## `optimizer.table-scan-node-partitioning-min-bucket-to-task-ratio`

- **Type:** {ref}`prop-type-ratio`
- **Default value:** `0.5`
- **Session property:** `table_scan_node_partitioning_min_bucket_to_task_ratio`

Specifies minimal bucket to task ratio that has to be matched or exceeded in order
to use table scan node partitioning. When the table bucket count is small
compared to the number of workers, then the table scan is distributed across
all workers for improved parallelism.

## `optimizer.colocated-joins-enabled`

- **Type:** {ref}`prop-type-boolean`
- **Default value:** `true`
- **Session property:** `colocated_join`

Use co-located joins when both sides of a join have the same table partitioning on the join keys
and the conditions for `optimizer.use-table-scan-node-partitioning` are met.
For example, a join on bucketed Hive tables with matching bucketing schemes can
avoid exchanging data between workers using a co-located join to improve query performance.

## `optimizer.filter-conjunction-independence-factor`

- **Type:** {ref}`prop-type-ratio`
- **Default value:** `0.75`
- **Min allowed value:** `0`
- **Max allowed value:** `1`
- **Session property:** `filter_conjunction_independence_factor`

Scales the strength of independence assumption for estimating the selectivity of
the conjunction of multiple predicates. Lower values for this property will produce
more conservative estimates by assuming a greater degree of correlation between the
columns of the predicates in a conjunction. A value of `0` results in the
optimizer assuming that the columns of the predicates are fully correlated and only
the most selective predicate drives the selectivity of a conjunction of predicates.

## `optimizer.join-multi-clause-independence-factor`

- **Type:** {ref}`prop-type-ratio`
- **Default value:** `0.25`
- **Min allowed value:** `0`
- **Max allowed value:** `1`
- **Session property:** `join_multi_clause_independence_factor` 

Scales the strength of independence assumption for estimating the output of a
multi-clause join. Lower values for this property will produce more
conservative estimates by assuming a greater degree of correlation between the
columns of the clauses in a join. A value of `0` results in the optimizer
assuming that the columns of the join clauses are fully correlated and only
the most selective clause drives the selectivity of the join.

## `optimizer.non-estimatable-predicate-approximation.enabled`

- **Type:** {ref}`prop-type-boolean`
- **Default value:** `true`
- **Session property:** `non_estimatable_predicate_approximation_enabled`

Enables approximation of the output row count of filters whose costs cannot be
accurately estimated even with complete statistics. This allows the optimizer to
produce more efficient plans in the presence of filters which were previously
not estimated.

## `optimizer.join-partitioned-build-min-row-count`

- **Type:** {ref}`prop-type-integer`
- **Default value:** `1000000`
- **Min allowed value:** `0`
- **Session property:** `join_partitioned_build_min_row_count`

The minimum number of join build side rows required to use partitioned join lookup.
If the build side of a join is estimated to be smaller than the configured threshold,
single threaded join lookup is used to improve join performance.
A value of `0` disables this optimization.

## `optimizer.min-input-size-per-task`

- **Type:** {ref}`prop-type-data-size`
- **Default value:** `5GB`
- **Min allowed value:** `0MB`
- **Session property:** `min_input_size_per_task`

The minimum input size required per task. This will help optimizer to determine hash
partition count for joins and aggregations. Limiting hash partition count for small queries
increases concurrency on large clusters where multiple small queries are running concurrently.
When protocol spooling is enabled on a distributed root stage, estimated spooled output size
and row count can raise the partition count above the input-based estimate.
The estimated value will always be between `min_hash_partition_count` and
`max_hash_partition_count` session property.
A value of `0MB` disables this optimization.

## `optimizer.min-input-rows-per-task`

- **Type:** {ref}`prop-type-integer`
- **Default value:** `10000000`
- **Min allowed value:** `0`
- **Session property:** `min_input_rows_per_task`

The minimum number of input rows required per task. This will help optimizer to determine hash
partition count for joins and aggregations. Limiting hash partition count for small queries
increases concurrency on large clusters where multiple small queries are running concurrently.
When protocol spooling is enabled on a distributed root stage, estimated spooled output size
and row count can raise the partition count above the input-based estimate.
The estimated value will always be between `min_hash_partition_count` and
`max_hash_partition_count` session property.
A value of `0` disables this optimization.

## `optimizer.use-cost-based-partitioning`

- **Type:** {ref}`prop-type-boolean`
- **Default value:** `true`
- **Session property:** `use_cost_based_partitioning`

When enabled the cost based optimizer is used to determine if repartitioning the output of an
already partitioned stage is necessary.

## `optimizer.share-common-fragments`

- **Type:** {ref}`prop-type-boolean`
- **Default value:** `false`
- **Session property:** `share_common_fragments`

Compute identical parts of a query only once. A query that references a common
table expression several times is planned with one copy of the expression per
reference. When the copies are identical, only one of them is executed, and its
result is read by every reference. Copies that use nondeterministic functions,
such as `random()`, or table functions, such as `query`, are not shared. A shared
copy also returns the same rows to every reference when the result of the
expression is not fully determined, for example with `LIMIT` and no `ORDER BY`.

{doc}`/sql/explain` and {doc}`/sql/explain-analyze` show `Output consumers`, the
number of consumers that read the result, for each fragment with a shared result.
When no fragment has this line, nothing was shared. {doc}`/sql/explain-analyze`
also shows how much of each shared result was spilled. The spilled data in the
statistics of the query does not include these bytes.

Dynamic filters that only some of the copies use are not applied to the shared
copy. Copies are therefore not shared when each of them alone would read less of a
large table, or when a large table without its filter would feed the build side of
a join. Copies are also not shared when their readers need the result
partitioned in different ways, or when they contain lambda expressions. Sharing is
not applied when [fault-tolerant execution](/admin/fault-tolerant-execution) is
enabled.

## `optimizer.share-common-fragments-max-size`

- **Type:** {ref}`prop-type-data-size`
- **Default value:** None when shared results can be spilled, otherwise `256MB`
- **Session property:** `share_common_fragments_max_size`

The maximum estimated size of a shared result. When there is a limit, results with
a larger or an unknown estimated size are not shared. By default, there is no limit
when shared results can be spilled. When this property is configured, the session
property can change the limit but not remove it.

With slow spill storage, sharing a table scan that returns a lot of data can be
slower than reading the table again. Set a limit to avoid this.

A shared result is kept until every reference has read it, because the references
can wait for each other, for example the build and the probe side of a join. What
exceeds `sink.max-buffer-size` is spilled when `spiller-spill-path` or
[](spill-object-storage) is configured and `spillable-output-buffer.enabled` is
`true`. The spilled data counts against the spill limits, and the query fails when
neither local disk nor object storage can take more of it, as described in
{doc}`properties-exchange`. The coordinator decides whether results can be spilled,
so configure spilling and `spillable-output-buffer.enabled` on all nodes, including
the coordinator.

Without spilling, the whole result is kept in memory. A query with a shared result
can then use more memory than without sharing when the estimate is too low.
