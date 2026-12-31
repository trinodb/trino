# Spilling properties

These properties control {doc}`spill`.

## `spill-enabled`

- **Type:** {ref}`prop-type-boolean`
- **Default value:** `false`
- **Session property:** `spill_enabled`

Try spilling memory to disk to avoid exceeding memory limits for the query.

Spilling works by offloading memory to disk. This process can allow a query with a large memory
footprint to pass at the cost of slower execution times. Spilling is supported for
aggregations, joins (inner and outer), sorting, and window functions. This property does not
reduce memory usage required for other join types.

## `spiller-spill-path`

- **Type:** {ref}`prop-type-string`
- **No default value.** Must be set when spilling is enabled

Directory where spilled content is written. It can be a comma separated
list to spill simultaneously to multiple directories, which helps to utilize
multiple drives installed in the system.

It is not recommended to spill to system drives. Most importantly, do not spill
to the drive on which the JVM logs are written, as disk overutilization might
cause JVM to pause for lengthy periods, causing queries to fail.

## `spiller-max-used-space-threshold`

- **Type:** {ref}`prop-type-ratio`
- **Default value:** `0.9`

The fraction of the disk of a spill path that may be in use. The threshold
applies to the whole disk and not only to the spill files on it. A spill path
whose disk has no room left under the threshold is not used for new spills, and
a spill that needs more room than the disk has left under it fails.

The `alluxio` [file system cache](/object-storage/file-system-cache) and the
temporary files of sorted writes on the same disk stay within the threshold too.
The cache gives space back when spilling needs it, so a disk that is full of
cached data still counts as available. The threshold is enforced by reclaiming
cache space and can be exceeded until a later disk space reading triggers a
successful reclaim.

## `spiller-threads`

- **Type:** {ref}`prop-type-integer`
- **Default value:** The number of spill directories multiplied by 2, with a minimum
  value of 4.

Number of spiller threads. Increase this value if the default is not able
to saturate the underlying spilling device (for example, when using RAID).

## `max-spill-per-node`

- **Type:** {ref}`prop-type-data-size`
- **Default value:** `100GB`

Max spill space to use by all queries on a single node. This only needs to be
configured on worker nodes.

## `query-max-spill-per-node`

- **Type:** {ref}`prop-type-data-size`
- **Default value:** `100GB`

Max spill space to use by a single query on a single node. This only needs to be
configured on worker nodes.

## `aggregation-operator-unspill-memory-limit`

- **Type:** {ref}`prop-type-data-size`
- **Default value:** `4MB`

Limit for memory used for unspilling a single aggregation operator instance.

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
