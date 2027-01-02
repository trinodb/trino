# Spill to disk

## Overview

In the case of memory intensive operations, Trino allows offloading
intermediate operation results to disk. The goal of this mechanism is to
enable execution of queries that require amounts of memory exceeding per query
or per node limits.

The mechanism is similar to OS level page swapping. However, it is
implemented on the application level to address specific needs of Trino.

Properties related to spilling are described in {doc}`properties-spilling`.

:::{warning} 
The spill to disk feature and implementation are a legacy functionality of
Trino. Consider using [](/admin/fault-tolerant-execution) with the `task` retry
policy and a configured [](fte-exchange-manager).
:::

## Memory management and spill

By default, Trino kills queries, if the memory requested by the query execution
exceeds session properties `query_max_memory` or
`query_max_memory_per_node`. This mechanism ensures fairness in allocation
of memory to queries, and prevents deadlock caused by memory allocation.
It is efficient when there is a lot of small queries in the cluster, but
leads to killing large queries that don't stay within the limits.

To overcome this inefficiency, the concept of revocable memory was introduced. A
query can request memory that does not count toward the limits, but this memory
can be revoked by the memory manager at any time. When memory is revoked, the
query runner spills intermediate data from memory to disk and continues to
process it later.

In practice, when the cluster is idle, and all memory is available, a memory
intensive query may use all the memory in the cluster. On the other hand,
when the cluster does not have much free memory, the same query may be forced to
use disk as storage for intermediate data. A query that is forced to spill to
disk may have a longer execution time by orders of magnitude than a query that
runs completely in memory.

Please note that enabling spill-to-disk does not guarantee execution of all
memory intensive queries. It is still possible that the query runner fails
to divide intermediate data into chunks small enough so that every chunk fits into
memory, leading to `Out of memory` errors while loading the data from disk.

## Spill disk space

Spilling intermediate results to disk, and retrieving them back, is expensive
in terms of IO operations. Thus, queries that use spill likely become
throttled by disk. To increase query performance, it is recommended to
provide multiple paths on separate local devices for spill (property
`spiller-spill-path` in {doc}`properties-spilling`). When the same devices also
hold the [file system cache](/object-storage/file-system-cache), set
[`node.local-storage-path`](prop-node-local-storage-path) instead, which configures
both.

The system drive should not be used for spilling, especially not to the drive where the JVM
is running and writing logs. Doing so may lead to cluster instability. Additionally,
it is recommended to monitor the disk saturation of the configured spill paths.

Trino treats spill paths as independent disks (see [JBOD](https://wikipedia.org/wiki/Non-RAID_drive_architectures#JBOD)), so
there is no need to use RAID for spill.

## Spill compression

When spill compression is enabled with the [`spill-compression-codec`
property](/admin/properties-spilling), spilled pages are compressed, before
being written to disk. Enabling this feature can reduce disk IO at the cost of
extra CPU load to compress and decompress spilled pages.

## Spill encryption

When spill encryption is enabled (`spill-encryption-enabled` property in
{doc}`properties-spilling`), spill contents are encrypted with a randomly generated
(per spiller) secret key. Enabling this increases CPU load and reduces throughput
of spilling to disk, but can protect spilled data from being recovered from spill files.
Consider reducing the value of `memory-revoking-threshold` when spill
encryption is enabled, to account for the increase in latency of spilling.
That property has no effect on queries that run with V2 execution, which
`experimental.v2-execution-enabled` turns on.
A query fails when it reads an encrypted spilled page that was corrupted or
altered.

(spill-object-storage)=
## Spill to object storage

Local disks limit how much a query can spill. On clusters with
`experimental.v2-execution-enabled=true`, the parts of a query that support it can
also keep spilled data in object storage. They write to local disk first, and
Trino moves data to object storage when local spill gets close to
`max-spill-per-node`, or its disks get close to
`spiller-max-used-space-threshold`. On workers with neither
`node.local-storage-path` nor `spiller-spill-path`, they write to object storage
directly.

With `spill.tier.enabled=true`, task output that several consumers read uses object
storage in the same way, whatever the values of `experimental.v2-execution-enabled`
and `spill-enabled` are. See `spillable-output-buffer.enabled` in
{doc}`properties-exchange`.

All other parts of a query only spill to local disk. When they have to spill on a
worker with neither `node.local-storage-path` nor `spiller-spill-path`, the query
fails with the error `No spill paths configured`. Configure one of these two
properties unless you know that all of your queries that spill support object
storage.

To use object storage, add the following properties to [](config-properties) on
all nodes:

```properties
spill-enabled=true
spill.tier.enabled=true
```

Then create the file `etc/spill-storage.properties` on all nodes, with the
location and connection properties of the object storage. The following example
uses S3:

```properties
spill-storage.name=filesystem
fs.s3.enabled=true
fs.location=s3://example-bucket/spill/
s3.region=us-east-1
```

- `spill-storage.name` must be `filesystem`.
- `fs.location` is a directory only for spilled data, and must end with a slash.
  Never share it with a catalog or anything else, because the rule to
  [clean up object storage](spill-object-storage-cleanup) deletes everything in it.
  Clusters with different values of `node.environment` can share a location.
- Set one of `fs.s3.enabled`, `fs.azure.enabled`, or `fs.gcs.enabled` to `true`.
  The location must start with `s3://`, `abfs://` or `abfss://`, or `gs://`
  accordingly.
- Configure the file system with the properties from
  [](/object-storage/file-system-s3), [](/object-storage/file-system-azure), or
  [](/object-storage/file-system-gcs). The properties `s3.security-mapping.enabled`
  and `azure.multipart-write-enabled` are not supported for spill.

Data that can move to object storage is always encrypted, also while it is on local
disk, with a key for each spill file that only the cluster knows. The property
`spill-encryption-enabled` has no effect on it. The limits and buffer sizes are
described in [](prop-spill-object-storage).

Joins are currently slow to read spilled data back from object storage. When a join
spills, it writes the rows of the probe side in small files, and later reads each
file once for each part of the build side. With a `task.concurrency` of 32, many of
these reads fetch only about 16kB, and each is a request to the object storage.
Provide enough local disk space for queries with large joins.

(spill-object-storage-cleanup)=
### Clean up object storage

Trino deletes spilled data when the query no longer needs it. Data can remain when
a node crashes, is killed, or loses access to the object storage, or when it stops
while it still has many files to delete. Configure the object storage to expire
objects under the location after a time that is longer than your longest query.
For S3, also add a rule that deletes incomplete multipart uploads.

On Azure with a hierarchical namespace, deleting an object leaves its empty
directories behind, even when nothing fails. The expiration rule removes them, so
these storage accounts always need it.

(spill-object-storage-memory)=
### Memory for uploads

Each file that is being written to object storage needs memory for the data that
is not uploaded yet. A node can write many spill files at the same time, so the
defaults of the following properties are different from those for tables, to limit
the memory for each file:

:::{list-table} Upload properties in `etc/spill-storage.properties`
:widths: 40, 20, 40
:header-rows: 1

* - Property
  - Default for spill
  - Memory for each file
* - `s3.streaming.part-size`
  - `16MB`
  - `39MB`
* - `s3.streaming.max-concurrent-uploads`
  - `1`
  - Adds the part size, rounded up to a multiple of 8MB, for each further upload
* - `azure.write-block-size`
  - `8MB`
  - `17MB`
* - `azure.max-write-concurrency`
  - `1`
  - Adds the block size for each further upload
* - `gcs.write-block-size`
  - `8MB`
  - `8MB`
:::

S3 allows 10,000 parts for each object, so the default part size limits a spill
file to 156GB. Azure allows 50,000 blocks, which is 390GB with the default block
size. Increase the part size or block size if a query fails because it reaches
this limit. For example, a part size of `32MB` allows spill files of 312GB, and
requires 71MB of memory for each file.

## Supported operations

Not all operations support spilling to disk, and each handles spilling
differently. Currently, the mechanism is implemented for the following
operations.

### Joins

During the join operation, one of the tables being joined is stored in memory.
This table is called the build table. The rows from the other table stream
through and are passed onto the next operation, if they match rows in the build
table. The most memory-intensive part of the join is this build table.

When the task concurrency is greater than one, the build table is partitioned.
The number of partitions is equal to the value of the `task.concurrency`
configuration parameter (see {doc}`properties-task`).

When the build table is partitioned, the spill-to-disk mechanism can decrease
the peak memory usage needed by the join operation. When a query approaches the
memory limit, a subset of the partitions of the build table gets spilled to disk,
along with rows from the other table that fall into those same partitions. The
number of partitions, that get spilled, influences the amount of disk space needed.

Afterward, the spilled partitions are read back one-by-one to finish the join
operation.

With this mechanism, the peak memory used by the join operator can be decreased
to the size of the largest build table partition. Assuming no data skew, this
is `1 / task.concurrency` times the size of the whole build table.

### Aggregations

Aggregation functions perform an operation on a group of values and return one
value. If the number of groups you're aggregating over is large, a significant
amount of memory may be needed. When spill-to-disk is enabled, if there is not
enough memory, intermediate cumulated aggregation results are written to disk.
They are loaded back and merged with a lower memory footprint.

### Order by

If your trying to sort a larger amount of data, a significant amount of memory
may be needed. When spill to disk for `order by` is enabled, if there is not enough
memory, intermediate sorted results are written to disk. They are loaded back and
merged with a lower memory footprint.

### Window functions

Window functions perform an operator over a window of rows, and return one value
for each row. If this window of rows is large, a significant amount of memory may
be needed. When spill to disk for window functions is enabled, if there is not enough
memory, intermediate results are written to disk. They are loaded back and merged
when memory is available. There is a current limitation that spill does not work
in all cases, such as when a single window is very large.
