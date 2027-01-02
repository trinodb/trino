# Dynamic filtering

Dynamic filtering optimizations significantly improve the performance of queries
with selective joins by avoiding reading of data that would be filtered by join condition.

Consider the following query which captures a common pattern of a fact table `store_sales`
joined with a filtered dimension table `date_dim`:

> SELECT count(\*)
> FROM store_sales
> JOIN date_dim ON store_sales.ss_sold_date_sk = date_dim.d_date_sk
> WHERE d_following_holiday='Y' AND d_year = 2000;

Without dynamic filtering, Trino pushes predicates for the dimension table to the
table scan on `date_dim`, and it scans all the data in the fact table since there
are no filters on `store_sales` in the query. The join operator ends up throwing away
most of the probe-side rows as the join criteria is highly selective.

When dynamic filtering is enabled, Trino collects candidate values for join condition
from the processed dimension table on the right side of join. In the case of broadcast joins,
the runtime predicates generated from this collection are pushed into the local table scan
on the left side of the join running on the same worker.

Additionally, these runtime predicates are communicated to the coordinator over the network
so that dynamic filtering can also be performed on the coordinator during enumeration of
table scan splits.

For example, in the case of the Hive connector, dynamic filters are used
to skip loading of partitions which don't match the join criteria.
This is known as **dynamic partition pruning**.

After completing the collection of dynamic filters, the coordinator also distributes them
to worker nodes over the network for partitioned joins. This allows push down of dynamic
filters from partitioned joins into the table scans on the left side of that join.

The results of dynamic filtering optimization can include the following benefits:

- improved overall query performance
- reduced network traffic between Trino and the data source
- reduced load on the remote data source

Dynamic filtering is enabled by default. It can be disabled by setting either the
`enable-dynamic-filtering` configuration property, or the session property
`enable_dynamic_filtering` to `false`.

Support for push down of dynamic filters is specific to each connector,
and the relevant underlying database or storage system. The documentation for
specific connectors with support for dynamic filtering includes further details,
for example the {ref}`Hive connector <hive-dynamic-filtering>`
or the {ref}`Memory connector <memory-dynamic-filtering>`.

## Analysis and confirmation

Dynamic filtering depends on a number of factors:

- Planner support for dynamic filtering for a given join operation in Trino.
  Currently inner and right joins with `=`, `<`, `<=`, `>`, `>=` or
  `IS NOT DISTINCT FROM` join conditions, and
  semi-joins with `IN` conditions are supported.
- Connector support for utilizing dynamic filters pushed into the table scan at runtime.
  For example, the Hive connector can push dynamic filters into ORC and Parquet readers
  to perform stripe or row-group pruning.
- Connector support for utilizing dynamic filters at the splits enumeration stage.
- Size of right (build) side of the join.

You can take a closer look at the {doc}`EXPLAIN plan </sql/explain>` of the query
to analyze if the planner is adding dynamic filters to a specific query's plan.
For example, the explain plan for the above query can be obtained by running
the following statement:

```
EXPLAIN
SELECT count(*)
FROM store_sales
JOIN date_dim ON store_sales.ss_sold_date_sk = date_dim.d_date_sk
WHERE d_following_holiday='Y' AND d_year = 2000;
```

The explain plan for this query shows `dynamicFilterAssignments` in the
`InnerJoin` node with dynamic filter `df_370` collected from build symbol `d_date_sk`.
You can also see the `dynamicFilter` predicate as part of the Hive `ScanFilterProject`
operator where `df_370` is associated with probe symbol `ss_sold_date_sk`.
This shows you that the planner is successful in pushing dynamic filters
down to the connector in the query plan.

```text
...

Fragment 1 [SOURCE]
    Output layout: [count_3]
    Output partitioning: SINGLE []
    Aggregate(PARTIAL)
    │   Layout: [count_3:bigint]
    │   count_3 := count(*)
    └─ InnerJoin[(""ss_sold_date_sk"" = ""d_date_sk"")][$hashvalue, $hashvalue_4]
       │   Layout: []
       │   Estimates: {rows: 0 (0B), cpu: 0, memory: 0B, network: 0B}
       │   Distribution: REPLICATED
       │   dynamicFilterAssignments = {d_date_sk -> #df_370}
       ├─ ScanFilterProject[table = hive:default:store_sales, grouped = false, filterPredicate = true, dynamicFilters = {""ss_sold_date_sk"" = #df_370}]
       │      Layout: [ss_sold_date_sk:bigint, $hashvalue:bigint]
       │      Estimates: {rows: 0 (0B), cpu: 0, memory: 0B, network: 0B}/{rows: 0 (0B), cpu: 0, memory: 0B, network: 0B}/{rows: 0 (0B), cpu: 0, memory: 0B, network: 0B}
       │      $hashvalue := combine_hash(bigint '0', COALESCE(""$operator$hash_code""(""ss_sold_date_sk""), 0))
       │      ss_sold_date_sk := ss_sold_date_sk:bigint:REGULAR
       └─ LocalExchange[HASH][$hashvalue_4] (""d_date_sk"")
          │   Layout: [d_date_sk:bigint, $hashvalue_4:bigint]
          │   Estimates: {rows: 0 (0B), cpu: 0, memory: 0B, network: 0B}
          └─ RemoteSource[2]
                 Layout: [d_date_sk:bigint, $hashvalue_5:bigint]

Fragment 2 [SOURCE]
    Output layout: [d_date_sk, $hashvalue_6]
    Output partitioning: BROADCAST []
    ScanFilterProject[table = hive:default:date_dim, grouped = false, filterPredicate = ((""d_following_holiday"" = CAST('Y' AS char(1))) AND (""d_year"" = 2000))]
        Layout: [d_date_sk:bigint, $hashvalue_6:bigint]
        Estimates: {rows: 0 (0B), cpu: 0, memory: 0B, network: 0B}/{rows: 0 (0B), cpu: 0, memory: 0B, network: 0B}/{rows: 0 (0B), cpu: 0, memory: 0B, network: 0B}
        $hashvalue_6 := combine_hash(bigint '0', COALESCE(""$operator$hash_code""(""d_date_sk""), 0))
        d_following_holiday := d_following_holiday:char(1):REGULAR
        d_date_sk := d_date_sk:bigint:REGULAR
        d_year := d_year:int:REGULAR
```

During execution of a query with dynamic filters, Trino populates statistics
about dynamic filters in the QueryInfo JSON available through the
{doc}`/admin/web-interface`.
In the `queryStats` section, statistics about dynamic filters collected
by the coordinator can be found in the `dynamicFiltersStats` structure.

```text
"dynamicFiltersStats" : {
      "dynamicFilterDomainStats" : [ {
        "dynamicFilterId" : "df_370",
        "simplifiedDomain" : "[ SortedRangeSet[type=bigint, ranges=3, {[2451546], ..., [2451905]}] ]",
        "collectionDuration" : "2.34s"
      } ],
      "lazyDynamicFilters" : 1,
      "replicatedDynamicFilters" : 1,
      "totalDynamicFilters" : 1,
      "dynamicFiltersCompleted" : 1
}
```

Push down of dynamic filters into a table scan on the worker nodes can be
verified by looking at the operator statistics for that table scan.
`dynamicFilterSplitsProcessed` records the number of splits
processed after a dynamic filter is pushed down to the table scan.

```text
"operatorType" : "ScanFilterAndProjectOperator",
"totalDrivers" : 1,
"addInputCalls" : 762,
"addInputWall" : "0.00ns",
"addInputCpu" : "0.00ns",
"physicalInputDataSize" : "0B",
"physicalInputPositions" : 28800991,
"inputPositions" : 28800991,
"dynamicFilterSplitsProcessed" : 1,
```

Dynamic filters are reported as a part of the
{doc}`EXPLAIN ANALYZE plan </sql/explain-analyze>` in the statistics for
`ScanFilterProject` nodes.

```text
...

 └─ InnerJoin[("ss_sold_date_sk" = "d_date_sk")][$hashvalue, $hashvalue_4]
    │   Layout: []
    │   Estimates: {rows: 11859 (0B), cpu: 8.84M, memory: 3.19kB, network: 3.19kB}
    │   CPU: 78.00ms (30.00%), Scheduled: 295.00ms (47.05%), Output: 296 rows (0B)
    │   Left (probe) Input avg.: 120527.00 rows, Input std.dev.: 0.00%
    │   Right (build) Input avg.: 0.19 rows, Input std.dev.: 208.17%
    │   Distribution: REPLICATED
    │   dynamicFilterAssignments = {d_date_sk -> #df_370}
    ├─ ScanFilterProject[table = hive:default:store_sales, grouped = false, filterPredicate = true, dynamicFilters = {"ss_sold_date_sk" = #df_370}]
    │      Layout: [ss_sold_date_sk:bigint, $hashvalue:bigint]
    │      Estimates: {rows: 120527 (2.03MB), cpu: 1017.64k, memory: 0B, network: 0B}/{rows: 120527 (2.03MB), cpu: 1.99M, memory: 0B, network: 0B}/{rows: 120527 (2.03MB), cpu: 4.02M, memory: 0B, network: 0B}
    │      CPU: 49.00ms (18.85%), Scheduled: 123.00ms (19.62%), Output: 120527 rows (2.07MB)
    │      Input avg.: 120527.00 rows, Input std.dev.: 0.00%
    │      $hashvalue := combine_hash(bigint '0', COALESCE("$operator$hash_code"("ss_sold_date_sk"), 0))
    │      ss_sold_date_sk := ss_sold_date_sk:bigint:REGULAR
    │      Input: 120527 rows (1.03MB), Filtered: 0.00%
    │      Dynamic filters:
    │          - df_370, [ SortedRangeSet[type=bigint, ranges=3, {[2451546], ..., [2451905]}] ], collection time=2.34s
    |
...
```

## Dynamic filter collection thresholds

In order for dynamic filtering to work, the smaller dimension table
needs to be chosen as a join’s build side. The cost-based optimizer can automatically
do this using table statistics provided by connectors. Therefore, it is recommended
to keep {doc}`table statistics </optimizer/statistics>` up to date and rely on the
CBO to correctly choose the smaller table on the build side of join.

Collection of values of the join key columns from the build side for
dynamic filtering may incur additional CPU overhead during query execution.
Therefore, to limit the overhead of collecting dynamic filters
to the cases where the join operator is likely to be selective,
Trino defines thresholds on the size of dynamic filters collected from build side tasks.

Limits on the size of dynamic filters can be configured using the configuration
properties
`dynamic-filtering.max-distinct-values-per-driver`,
`dynamic-filtering.max-size-per-driver` ,
`dynamic-filtering.range-row-limit-per-driver`,
`dynamic-filtering.partitioned.max-distinct-values-per-driver`,
`dynamic-filtering.partitioned.max-size-per-driver` and
`dynamic-filtering.partitioned.range-row-limit-per-driver`.

The `dynamic-filtering.*` limits are applied
when dynamic filters are collected before build side is partitioned on join
keys (when broadcast join is chosen or when fault-tolerant execution is enabled).
The `dynamic-filtering.partitioned.*` limits are applied when dynamic filters
are collected after build side is partitioned on join keys
(when partitioned join is chosen and fault-tolerant execution is disabled).

The properties based on `max-distinct-values-per-driver` and `max-size-per-driver`
define thresholds for the size up to which dynamic filters are collected in a
distinct values data structure. When the build side exceeds these thresholds,
Trino switches to collecting min and max values per column to reduce overhead.
This min-max filter has much lower granularity than the distinct values filter.
However, it may still be beneficial in filtering some data from the probe side,
especially when a range of values is selected from the build side of the join.
The limits for min-max filters collection are defined by the properties
based on `range-row-limit-per-driver`.

## Waiting for dynamic filters

Before the coordinator enumerates the splits of a table scan, it can wait for
the dynamic filters of the scan, so that the connector can use them to prune
partitions and files. Each connector requests how long to wait, typically with
a `dynamic_filtering_wait_timeout` catalog session property. A connector that
requests no wait opts out.

The `dynamic-filtering.wait-policy` configuration property, or the
`dynamic_filtering_wait_policy` session property, selects how long a scan
waits:

- `FIXED`, the default, waits for the time the connector requests.
- `ADAPTIVE` also uses the query plan between the scan and the join producing
  the dynamic filter. It does not apply when `retry-policy` is `TASK`, where
  scans wait as under `FIXED`.

Under `ADAPTIVE`, a scan stops waiting as soon as its dynamic filters resolve,
and otherwise waits up to the longer of the time the connector requests and the
applicable one of the following limits:

- `dynamic-filtering.max-wait`, or the `dynamic_filtering_max_wait` session
  property, 60 seconds by default, from the first split request of the scan,
  when only streaming operators, such as filters, projections, exchanges,
  partial aggregations, and the probe side of other joins, lie between the scan
  and the join. The join holds the scan back until the build side finishes
  anyway, so the wait does not delay the query. The scan does not wait this long
  when the table statistics predict that the dynamic filter saves little work,
  because the scan sends too little data to the join or the dynamic filter
  removes too few rows.
- `dynamic-filtering.blocking-max-wait`, or the
  `dynamic_filtering_blocking_max_wait` session property, 10 seconds by default,
  from the start of query scheduling, when a blocking operator, such as a final
  aggregation or the build side of another join, lies between the scan and the
  join, and the table statistics predict that the dynamic filter removes most
  rows of the probe side at low wait cost relative to the probe work saved.
  When another dynamic filter, which table statistics do not account for, can
  reduce the build side of the join, the scan waits up to the same limit until
  that dynamic filter is collected, and keeps waiting only if the reduced build
  side makes the dynamic filter of the scan beneficial. The scan that consumes
  the other dynamic filter also waits up to
  `dynamic-filtering.blocking-max-wait`, so that the build side is reduced
  before the join runs.

In all other cases a scan waits for the time the connector requests.

In a chain of selective joins, the build side of each join can finish only after
its own scans waited for the dynamic filter of the join before it. A scan that
waits up to `dynamic-filtering.blocking-max-wait` for a beneficial dynamic
filter therefore goes on waiting while other dynamic filters reduce the build
side of the join, up to `dynamic-filtering.max-wait` from the start of query
scheduling. This requires that each scan of the build side that is subject to
these limits, even if it has already stopped waiting, has a dynamic filter that
is still worth waiting for, or that is known to remove at least half of its
rows. The scan stops waiting within about a second once that no longer holds.
Set `dynamic-filtering.blocking-max-wait` to `0s` to turn off both this longer
wait and the wait it extends.

## Bloom filters for partitioned joins

For a partitioned join, Trino can also collect a Bloom filter of the build-side
join keys of each partition, and use it to drop probe-side rows whose keys
cannot match before they are sent over the network to the join. This applies
to inner and right joins on equality conditions between keys of the same type,
and to `IN` predicates on keys of the same type that filter the rows of a
query. Inner joins do not use Bloom filters when [spilling to disk](/admin/spill)
is enabled, even if they never spill. Bloom filters require dynamic filtering to be enabled, and
are not used for queries with a retry policy other than `NONE`, such as queries
that run with [](/admin/fault-tolerant-execution). They are not applied to rows
that several parts of a query share, because the other parts need every row. See
`optimizer.share-common-fragments` in [](/admin/properties-optimizer).

Bloom filters are disabled by default. They can be enabled by setting either
the `dynamic-filtering.bloom-filter.enabled` configuration property, or the
session property `enable_bloom_dynamic_filtering` to `true`. The size of the
filters of one join is limited by `dynamic-filtering.bloom-filter.max-size`,
16 MB by default. The probe side waits up to
`dynamic-filtering.bloom-filter.wait-timeout`, or the
`bloom_dynamic_filtering_wait_timeout` session property, for the filter before
it sends rows unfiltered, 1 second by default.

The probe side starts filtering only once the coordinator has told it about the
join, about one task update after the join's tasks start, so a probe side that
finishes sooner sends all its rows unfiltered. The rows each partitioned output
tested and dropped, and how long it waited for the filter, are shown in the
operator metrics of [](/sql/explain-analyze) with the `VERBOSE` option.

## Dimension tables layout

Dynamic filtering works best for dimension tables where
table keys are correlated with columns.

For example, a date dimension key column should be correlated with a date column,
so the table keys monotonically increase with date values.
An address dimension key can be composed of other columns such as
`COUNTRY-STATE-ZIP-ADDRESS_ID` with an example value of `US-NY-10001-1234`.
This usage allows dynamic filtering to succeed even with a large number
of selected rows from the dimension table.

## Limitations

- Min-max dynamic filter collection is not supported for `DOUBLE`, `REAL` and unorderable data types.
- Dynamic filtering is not supported for `DOUBLE` and `REAL` data types when using `IS NOT DISTINCT FROM` predicate.
- Dynamic filtering is supported when the join key contains a cast from the build key type to the
  probe key type. Dynamic filtering is also supported in limited scenarios when there is an implicit
  cast from the probe key type to the build key type. For example, dynamic filtering is supported when
  the build side key is of `DOUBLE` type and the probe side key is of `REAL` or `INTEGER` type.
