# File system cache

Trino accesses files directly on object storage and remote file system storage.
This often involves the transfer of large amounts of data. The files are
retrieved from HDFS, or any other supported object storage, by multiple workers
and processed on these workers. Repeated queries with different parameters, or
even different queries from different users, often access, and therefore
transfer, the same objects.

Trino caches these files with a *cache manager*, configured on every node of the
cluster. Three cache managers are available:

* `alluxio` caches files on local disks with the help of the open source
  [Alluxio](https://github.com/Alluxio/alluxio) libraries, and can be used for
  caching table data.
* `local` caches files on local disks without using any additional libraries,
  and can be used instead of `alluxio` for caching table data.
* `memory` caches files on the Java heap, and is used by the coordinator to cache
  the metadata files it reads during query planning.

Caching of table data is available for catalogs using the following connectors:

* [](/connector/delta-lake)
* [](/connector/hive)
* [](/connector/iceberg)

(fs-cache-distributed)=
## Distributed caching

File system caching is distributed in Trino as part of the mechanism of any other
query processing. Query processing, detailed more in [](/overview/concepts) is
broken up into different stages, where tasks and splits are processed by
different nodes in the cluster. The lowest level splits retrieve data from the
data source with the help of the connector of the specific catalog. For
file system caching, these splits result in the retrieval of files from object
storage.

Different nodes process splits with data from objects storage randomly over
time, but with preference for using a fixed set of nodes for a given file. If
the preferred nodes are too busy, the split, and hence the caching, takes place
on a non-preferred, less busy node. File system caching keeps copies of the
retrieved files on a local cache storage, separate for each node. Over time the
same files from object storage are cached on any nodes that require the data
file for processing a specific task. Each cache on each node is managed
separately, following the TTL and size configuration, and cached files are
evicted from the cache.

You can limit the number of hosts that are preferred to process these tasks with
the `node-scheduler.cache-preferred-hosts-count` property in the coordinator's
`etc/config.properties`.
Query processing still uses all other nodes as required for the parallel
processing of tasks, and therefore potentially caches files on more nodes than
the preferred hosts only. A low setting, such as the default 2, can reduce the
overall size of the cache because it can reduce how often the same file is
cached on multiple nodes. A higher setting, up to the number of nodes in the
cluster, distributes the workload across more workers by default, and leads to
more resilience against node failures at the expense of effective cache size.

(fs-cache-benefits)=
## Benefits

Enabling caching can result in the following significant benefits:

**Reduced load on storage**

Every retrieved and cached file avoids repeated retrieval from the storage in
subsequent queries on the same worker. As a result the storage system does not
have to provide the file again and again.

For example, if your query accesses 100MB of files from the storage, the first
time the query runs 100MB are downloaded and cached. Any following query uses
these files. If your users run another 100 queries accessing the same files,
your storage system does not have to provide all data repeatedly. Without
caching it has to provide the same files again and again, resulting in up to
10GB of total files to serve.

**Increased query performance**

Caching can provide significant performance benefits, by avoiding the repeated
network transfers and instead accessing copies of the files from a local
cache. Performance gains are more significant if the performance of directly
accessing the storage is low compared to accessing the local cache.

For example, if you access storage in a different network, different data
center, or even different cloud-provider region query performance is slow. Adding
caching using fast, local storage has a significant impact and makes your
queries much faster.

On the other hand, if your storage is already running at very high performance
for I/O and network access, and your local cache storage is at similar speeds,
or even slower, performance benefits can be minimal.

**Reduced query costs**

A result of the reduced load on the storage, mentioned earlier, is significantly
reduced network traffic and access to storage. Network traffic and access, often
in the form of API access, are often a considerable cost factor, specifically
also when hosted in public cloud provider systems.

(fs-cache-configuration)=
## Configuration

Configuring the cache takes two steps:

1. Set `node.local-storage-path`, as described in [](fs-cache-local-storage), or
   configure one or more [cache managers](fs-cache-managers) on every node of the
   cluster. All nodes must use the same configuration.
2. Enable caching in each catalog that must use it, as described in
   [](fs-cache-catalogs).

(fs-cache-local-storage)=
### Local storage of the node

When nodes have fast local disks, set
[`node.local-storage-path`](prop-node-local-storage-path) to a directory on each
disk in `etc/config.properties` on every node, instead of configuring a cache
manager:

```properties
node.local-storage-path=/mnt/nvme0,/mnt/nvme1
```

Trino then uses the `local` cache manager and shares the disks with
[spilling](/admin/spill), as described for that property. Catalogs still have to
[enable caching](fs-cache-catalogs).

To change other properties of the cache, such as `fs.cache.ttl`, add a cache
manager configuration with `cache-manager.name=local` and without
`fs.cache.directories`.

(fs-cache-managers)=
### Cache managers

Cache managers are configured per node, not per catalog. Set
`cache-manager.config-files` in the node's `etc/config.properties` to a
comma-separated list of properties files, one per cache manager:

```properties
cache-manager.config-files=etc/cache-manager-alluxio.properties,etc/cache-manager-memory.properties
```

Every listed file must set `cache-manager.name` to the name of the cache
manager, followed by that manager's own properties. For example
`etc/cache-manager-alluxio.properties`:

```properties
cache-manager.name=alluxio
fs.cache.directories=/tmp/trino-cache
fs.cache.max-sizes=500GB
```

A cluster can load at most one cache manager for each kind of caching, and
therefore either `alluxio` or `local`, but not both. Loading
both `alluxio` and `memory` therefore uses `alluxio` for table data, since it is
the only one that can cache more data than fits on the heap, and `memory` for
coordinator metadata caching of catalogs that do not enable table data caching.

Trino loads the `memory` cache manager with default configuration unless
`cache-manager.config-files` lists it, so that the coordinator caches metadata
files even when only `alluxio` or `local` is listed. List `memory` explicitly to change its
configuration.

:::{list-table} Alluxio cache manager properties
:widths: 25, 75
:header-rows: 1

* - Property
  - Description
* - `fs.cache.directories`
  - Required, comma-separated list of absolute paths to directories to use for
    caching. All directories must exist on the coordinator and all workers.
    Trino must have read and write permissions for files and nested directories.
    A valid example with only one directory is `/tmp/trino-cache`.

    All catalogs with caching enabled share these directories, and entries are
    separated by catalog within the cache.
* - `fs.cache.max-sizes`
  - Comma-separated list of maximum [data sizes](prop-type-data-size) for each
    caching directory. Order of values must be identical to the directories
    list. Configuring either `fs.cache.max-sizes` or
    `fs.cache.max-disk-usage-percentages` is required.
* - `fs.cache.max-disk-usage-percentages`
  - Comma-separated list of maximum percentage values of the used disk for each
    directory. Each value is an integer between 1 and 100. Order of values must
    be identical to the directories list. If multiple directories use the same
    disk, ensure that total percentages per drive remains below 100 percent.
    On a disk shared with spill directories, the cache is also limited by
    [`spiller-max-used-space-threshold`](/admin/properties-spilling), which can
    be exceeded until a later disk space reading triggers a successful reclaim
    of cache space.
    Configuring either `fs.cache.max-sizes` or
    `fs.cache.max-disk-usage-percentages` is required.
* - `fs.cache.ttl`
  -  The maximum [duration](prop-type-duration) for objects to remain in the cache
     before eviction. Defaults to `7d`. The minimum value of `0s` means that caching
     is effectively turned off.
* - `fs.cache.page-size`
  - The page [data size](prop-type-data-size) used for caching data. Each transfer of files
    uses at least this amount of data. Defaults to `1MB`. Values must be between
    `64kB` and `15MB`. Larger value potentially result in too much data transfer
    smaller values are less efficient since they result in more individual downloads.
:::

The `alluxio` and `local` cache managers can serve the contents and lengths of
files that Iceberg and Delta Lake treat as immutable until `fs.cache.ttl`
expires, even if the files are deleted or overwritten outside Trino.
When a connector supplies the file size, Trino uses it instead of a remembered
length and does not remember it for later requests.
Delta Lake transaction log files are always checked in storage when opened.

The `local` cache manager uses the same properties and default values as the
`alluxio` cache manager, with the following differences:

* Every directory can only be used by one Trino server. Trino fails to start when
  another server on the same machine uses the directory.
* Directories must be on a file system that supports hard links, such as ext4 or
  XFS.
* The maximum size accounts for the disk space of the cached files, in blocks of
  4kB and with a minimum of 16kB for each page. Trino removes the least frequently
  read files when 95 percent of the maximum size is in use, or when the disk is
  full.
* The cache keeps 5 percent of its maximum size for the most frequently read
  files when it gives space back to spilling on the same disk. After the spilled
  data is deleted, the cache grows back to its maximum size over 10 minutes.
* The additional property `fs.cache.page-protection` selects how cached data is
  protected on the disks:
  * `NONE`, the default, detects most, but not all, data that was lost in a power
    loss, and does not notice when a disk returns wrong data. Use `CHECKSUM` to
    detect these.
  * `CHECKSUM` detects any accidental damage of cached data, at the cost of
    computing a checksum for every read.
  * `ENCRYPTED` encrypts cached data with AES-256-GCM, which also detects any
    damage or manipulation. The number, size, and age of the cached files remain
    visible.

  Damaged data is retrieved from object storage again. Changing the property
  deletes the previously cached data, but does not overwrite it on the disks.
* The additional property `fs.cache.encryption-key` sets the key for `ENCRYPTED`,
  a 256 bit, base64-encoded secret. Create a suitable value with the command
  `openssl rand -base64 32`, and use [secrets](/security/secrets) to keep it out
  of the properties file. After changing the key, previously cached data is
  deleted. Without a configured key, every server uses a random key that only
  exists in memory, and its cache is empty after a restart.
* Cached data is otherwise kept when Trino restarts. After changing the page
  size, or the number, order, or relative sizes of several directories, previously
  cached data is no longer used and is removed over time.
* When Trino caches the first page of a file, it also stores the file length it
  got from storage, and reuses it while that page is cached and unexpired. A
  successful read that skips the first page and reaches the last page also keeps
  the length in a fixed in-memory table of 16,384 entries per node, where another
  file can take its place. Lengths are neither stored nor reused when the
  connector supplies the file size or checks the file on every open. The
  `fs.cache.ttl` period starts at the original length lookup.
* Deleting or renaming a directory through Trino does not invalidate remembered
  file lengths beneath it, so cached files in that directory may remain readable
  until `fs.cache.ttl` expires.
* Setting `fs.cache.ttl` to `0s` turns off caching.

To change from `alluxio` to `local`, set `cache-manager.name=local` on all nodes,
and delete the content of the cache directories before starting Trino. Trino does
not use or remove the files of the `alluxio` cache manager.

:::{list-table} Memory cache manager properties
:widths: 25, 75
:header-rows: 1

* - Property
  - Description
* - `fs.memory-cache.max-size`
  - Maximum total [data size](prop-type-data-size) of the cache on the heap.
    Defaults to two percent of the maximum heap size.
* - `fs.memory-cache.max-content-length`
  - Maximum [data size](prop-type-data-size) of a single cached file. Larger
    files are read directly from storage and never cached. Defaults to `8MB`,
    and must not exceed `15MB`.
* - `fs.memory-cache.ttl`
  - The maximum [duration](prop-type-duration) for files to remain in the cache
    before eviction. Defaults to `1h`.
:::

(fs-cache-catalogs)=
### Catalog configuration

Set `fs.cache.enabled` to `true` in the catalog properties file of every catalog
that must cache table data:

```properties
fs.cache.enabled=true
```

Every node must have a cache manager that can cache table data when a catalog
enables caching, either `alluxio` or `local`, which `node.local-storage-path` also
provides. Trino fails to start the catalog otherwise.

A catalog that enables table data caching serves coordinator metadata reads
from the same cache manager as well and does not use the `memory` cache.

## Monitoring

The Alluxio cache manager exposes the
[Alluxio JMX client metrics](https://docs.alluxio.io/ee-da/user/stable/en/reference/Metrics-List.html#client-metrics)
under the `org.alluxio` package, and metrics on external reads and cache reads
per catalog under `io.trino.blob.cache.alluxio:type=AlluxioCacheStats,name=<catalog>`.

The local cache manager exposes per-catalog metrics under
`io.trino.blob.cache.local:type=LocalBlobCacheStats,name=<catalog>`, and metrics
for all cache directories of the node, including the disk space in use, under
`io.trino.blob.cache.local:name=LocalBlobCache`.

The memory cache manager exposes per-catalog metrics under
`io.trino.blob.cache.memory:type=MemoryBlobCacheStats,name=<catalog>`, and metrics
for the shared cache under `io.trino.blob.cache.memory:name=MemoryBlobCache`.

The cache code uses [OpenTelemetry tracing](/admin/opentelemetry).

(fs-cache-migration)=
## Migration from catalog-level caching

In earlier versions the Alluxio cache was configured with `fs.cache.*`
properties in each catalog properties file. When upgrading:

* Move `fs.cache.directories`, `fs.cache.max-sizes`,
  `fs.cache.max-disk-usage-percentages`, `fs.cache.ttl`, and
  `fs.cache.page-size` out of the catalog properties files and into an
  `alluxio` cache manager properties file on every node. Catalogs keep only
  `fs.cache.enabled`.
* Catalogs no longer need separate cache directories. All catalogs that enable
  caching share the directories of the node's cache manager.
* Existing cached data on disk is not reused, because cache entries are
  identified differently. The cache repopulates from storage on the first
  queries after the upgrade, and the previous cache directory contents are
  evicted by the configured size limit.
* JMX object names changed. The Alluxio cache statistics moved from
  `io.trino.filesystem.alluxio:type=AlluxioCacheStats,name=<catalog>` to
  `io.trino.blob.cache.alluxio:type=AlluxioCacheStats,name=<catalog>`, and the
  Hive connector's `io.trino.plugin.hive.fs:type=TrinoFileSystemCache` bean no
  longer exists. Update dashboards and alerts accordingly.

## Recommendations

The speed of the local cache storage is crucial to the performance of the cache.
The most common and cost-efficient approach is to attach high-performance SSD
disks or equivalent storage. Fast cache performance can also be achieved with a
RAM disk used as an in-memory cache.

In all cases, avoid using the root partition and disk of the node. Instead
attach one or more dedicated storage devices for the cache on each node. Storage
should be local, dedicated on each node, and not shared with other
applications.

A cache directory can use the same disk as the [spill](/admin/spill) directories
of the node. The cache then gives space back when spilling needs it, and the
cache and spill together are limited by
[`spiller-max-used-space-threshold`](/admin/properties-spilling) of that disk.
The threshold is enforced by reclaiming cache space and can be exceeded until a
later disk space reading triggers a successful reclaim.
On such a disk the cache holds less than `fs.cache.max-sizes` or
`fs.cache.max-disk-usage-percentages` allow whenever that threshold is lower.

Your deployment method for Trino decides how to attach storage and create the
directories for caching. Typically you need to connect a fast storage system,
like an SSD drive, and ensure that it is mounted on the configured path.
