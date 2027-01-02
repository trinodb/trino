# Spilling properties

These properties control {doc}`spill`.

(prop-node-local-storage-path)=
## `node.local-storage-path`

- **Type:** {ref}`prop-type-string`
- **No default value.**

Directory on a fast local disk of the node, such as an NVMe instance store, for
data that Trino can lose at any time. Use a comma separated list with one
directory for each disk. The directories must exist, and every directory can only
be used by one Trino server. Set the property on all nodes, including the
coordinator, as some joins only spill when it is set there too.

Trino uses the disks for both spilling and caching, without any other
configuration:

- Spilled data is written to the `spill` subdirectory. `max-spill-per-node` and
  `query-max-spill-per-node` default to the size of the disks, so that only
  `spiller-max-used-space-threshold` limits how much can be spilled. When
  `experimental.v2-execution-enabled` is `true`, `spill-enabled` defaults to
  `true`.
- The `local` cache manager keeps the
  [file system cache](/object-storage/file-system-cache) in the `cache`
  subdirectory. The cache uses up to 85 percent of each disk, and gives the space
  back when spilling needs it. Only catalogs with `fs.cache.enabled` set to `true`
  use the cache.

Explicitly configured spill properties take precedence over these defaults. Trino
fails to start when this property is used together with `spiller-spill-path`, with
`fs.cache.directories` in a cache manager configuration, or with the `alluxio`
cache manager.

## `spill-enabled`

- **Type:** {ref}`prop-type-boolean`
- **Default value:** `false`, or `true` when `node.local-storage-path` is set and
  `experimental.v2-execution-enabled` is `true`
- **Session property:** `spill_enabled`

Try spilling memory to disk to avoid exceeding memory limits for the query.

Spilling works by offloading memory to disk. This process can allow a query with a large memory
footprint to pass at the cost of slower execution times. Spilling is supported for
aggregations, joins (inner and outer), sorting, and window functions. This property does not
reduce memory usage required for other join types.

## `spiller-spill-path`

- **Type:** {ref}`prop-type-string`
- **Default value:** The `spill` subdirectory of each directory in
  `node.local-storage-path`. Must be set when spilling to local disk is enabled
  without `node.local-storage-path`. Optional when `spill.tier.enabled` is
  `true`, see [](spill-object-storage).

Directory where spilled content is written. It can be a comma separated
list to spill simultaneously to multiple directories, which helps to utilize
multiple drives installed in the system.

Task output that several consumers read is also spilled there, even when
`spill-enabled` is `false`. See `spillable-output-buffer.enabled` in
{doc}`properties-exchange`.

It is not recommended to spill to system drives. Most importantly, do not spill
to the drive on which the JVM logs are written, as disk overutilization might
cause JVM to pause for lengthy periods, causing queries to fail.

## `spiller-max-used-space-threshold`

- **Type:** {ref}`prop-type-ratio`
- **Default value:** `0.9`

The fraction of the disk of a spill path that may be in use. The threshold
applies to the whole disk and not only to the spill files on it. A spill path
whose disk has no room left under the threshold is not used for new spills, and
a spill that needs more room than the disk has left under it fails, unless it can
continue in [object storage](spill-object-storage).

The [file system cache](/object-storage/file-system-cache), the [cached
copies of spilled data](prop-spill-tier-read-cache-enabled), and the temporary
files of sorted writes on the same disk stay within the threshold too. The caches
give space back when spilling needs it, so a disk that is full of cached data
still counts as available. The threshold is enforced by reclaiming cache space and
can be exceeded until a later disk space reading triggers a successful reclaim.

## `spiller-threads`

- **Type:** {ref}`prop-type-integer`
- **Default value:** The number of spill directories multiplied by 2, with a minimum
  value of 4.

Number of spiller threads. Increase this value if the default is not able
to saturate the underlying spilling device (for example, when using RAID).

## `max-spill-per-node`

- **Type:** {ref}`prop-type-data-size`
- **Default value:** `100GB`, or the total size of the disks when
  `node.local-storage-path` is set

Max spill space to use by all queries on a single node. This only needs to be
configured on worker nodes. When `spill.tier.enabled` is `true`, this limits only
the spill on local disk. Spilled data that can move to
[object storage](spill-object-storage) does so when local spill gets close to the
limit. Any other spill still fails the query when it exceeds the limit.

## `query-max-spill-per-node`

- **Type:** {ref}`prop-type-data-size`
- **Default value:** `100GB`, or the total size of the disks when
  `node.local-storage-path` is set

Max spill space to use by a single query on a single node. This only needs to be
configured on worker nodes. When `spill.tier.enabled` is `true`, this limits only
the spill on local disk. A spill that can move to
[object storage](spill-object-storage) continues there when it reaches the limit.
Any other spill still fails the query when it exceeds the limit.

## `aggregation-operator-unspill-memory-limit`

- **Type:** {ref}`prop-type-data-size`
- **Default value:** `4MB`

Limit for memory used for unspilling a single aggregation operator instance. V2
execution, which `experimental.v2-execution-enabled` turns on, ignores this
property.

(prop-spill-compression-codec)=
## `spill-compression-codec`

- **Type:** {ref}`prop-type-string`
- **Allowed values:** `NONE`, `LZ4`, `ZSTD`
- **Default value:** `NONE`

The compression codec to use when spilling pages to disk.

## `spill-encryption-enabled`

- **Type:** {ref}`prop-type-boolean`
- **Default value:** `false`

Enables using a randomly generated secret key (per spill file) to encrypt and decrypt
data spilled to disk.

(prop-spill-object-storage)=
## Object storage

These properties control [spill to object storage](spill-object-storage). They
belong in [](config-properties), and only take effect when `spill.tier.enabled` is
`true`.

### `spill.tier.enabled`

- **Type:** {ref}`prop-type-boolean`
- **Default value:** `false`

For the parts of a query that [support it](spill-object-storage), move spilled data
to object storage when the local disks fill up, or write it there directly when
neither `node.local-storage-path` nor `spiller-spill-path` is set. Requires the
object storage to be configured in `etc/spill-storage.properties`.

### `max-remote-spill-per-node`

- **Type:** {ref}`prop-type-data-size`
- **Default value:** `1TB`

Maximum spill in object storage for all queries on a single node. A query fails
when its spill has to go to object storage and would exceed the limit. Spill that
is still on local disk stays there.

### `query-max-remote-spill-per-node`

- **Type:** {ref}`prop-type-data-size`
- **Default value:** `1TB`

Maximum spill in object storage for a single query on a single node. A query fails
when its spill has to go to object storage and would exceed the limit. Spill that
is still on local disk stays there.

### `spill.tier.max-concurrent-uploads`

- **Type:** {ref}`prop-type-integer`
- **Default value:** `4`
- **Minimum value:** `1`

Maximum number of objects that a node uploads to object storage at the same time,
without the files that it writes there directly. Each upload needs the [memory for
one file](spill-object-storage-memory) and a copy buffer of 1MB, which together is
40MB for S3 with the default values. This memory is not part of the query memory.
Include it in {ref}`prop-resource-memory-heap-headroom-per-node`.

### `spill.tier.min-remote-object-size`

- **Type:** {ref}`prop-type-data-size`
- **Default value:** `8MB`
- **Maximum value:** `64MB`

Spill files smaller than this value stay on local disk until the disk is nearly
full. In object storage, several of them are combined into one object.

### `spill.tier.min-residency`

- **Type:** {ref}`prop-type-duration`
- **Default value:** `15s`

Minimum time that a complete spill file stays on local disk before it moves to
object storage, unless the disk is nearly full. Many files are deleted before this
time is over, and never need an upload.

(prop-spill-tier-read-cache-enabled)=
### `spill.tier.read-cache-enabled`

- **Type:** {ref}`prop-type-boolean`
- **Default value:** `true`

Keep a copy on local disk of data in object storage that a query reads more than
once, while the disk has room under `spiller-max-used-space-threshold`. The copies
on a node use up to `max-spill-per-node` in addition to the spill itself, and are
deleted when spilling needs the space. Currently, only task output that several
consumers read is kept, as described for `spillable-output-buffer.enabled` in
{doc}`properties-exchange`.

### `spill.remote.max-merge-fan-in`

- **Type:** {ref}`prop-type-integer`
- **Default value:** `12`
- **Minimum value:** `2`

Number of files in object storage that one merge reads at the same time. To stay
within it, a merge first combines smaller files. When the query has too little
memory or spill space for that, the merge reads more files at once.

### `spill.remote.min-read-chunk-size`

- **Type:** {ref}`prop-type-data-size`
- **Default value:** `4MB`
- **Minimum value:** `4kB`
- **Maximum value:** `64MB`

Minimum size of a read from object storage, as long as
`spill.remote.read-buffer-pool-size` allows it.

### `spill.remote.read-buffer-pool-size`

- **Type:** {ref}`prop-type-data-size`
- **Default value:** `256MB`

Memory on each node to read from object storage in chunks of
`spill.remote.min-read-chunk-size` when a query has less memory for its reads, and
to hold data until it is in the local cache. It also covers what the client for the
object storage needs during each read: up to three more chunks for Azure, one more
for Google Cloud Storage, and none for S3. An eighth of the pool, usually at most
32MB, is kept for filling the local cache. When that is too little to read one
chunk, nothing is kept: with S3 in a pool smaller than eight times
`spill.remote.min-read-chunk-size`, with Google Cloud Storage in one smaller than 16
times, and with Azure in one smaller than 32 times. This memory is not part of the
query memory. Include it in {ref}`prop-resource-memory-heap-headroom-per-node`.

### `spill.remote.write-buffer-pool-size`

- **Type:** {ref}`prop-type-data-size`
- **Default value:** `256MB`

Memory on each node for data that is written to object storage without using the
local disk first. It limits how many files are written this way at the same time.
Each file needs the [memory for one file](spill-object-storage-memory) and 1MB for
the data on its way there. Until its first `spill.tier.min-remote-object-size` of
data is written, it also needs memory of that size and another 1MB. With the default
values for S3, a file needs 49MB at first and 40MB later, so five files can start at
the same time.

This memory is not part of the query memory. Include it in
{ref}`prop-resource-memory-heap-headroom-per-node`. A file that needs more memory
than the whole pool gets the pool to itself, and then uses more than the pool size.
The heap headroom must therefore cover at least one full file, even when the pool is
smaller.
