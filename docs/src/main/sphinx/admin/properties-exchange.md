# Exchange properties

Exchanges transfer data between Trino nodes for different stages of
a query. Adjusting these properties may help to resolve inter-node
communication issues or improve network utilization.

Additionally, you can configure the exchange [HTTP client usage](/admin/properties-http-client).

## `exchange.adaptive-compression-enabled`

- **Type:** {ref}`prop-type-boolean`
- **Default value:** `false`
- **Session property:** `exchange_adaptive_compression_enabled`

Spend less CPU compressing exchange data that does not compress, with
[](prop-exchange-compression-codec) set to `LZ4` or `ZSTD`. Pages are
compressed in parts of 256 KiB. After a part fails to compress, the part at the
same position of a growing number of following pages is sent uncompressed
without trying, up to 60 pages. Data that always compresses is compressed as
without this property, but data that changes from incompressible to
compressible can be sent uncompressed for up to 60 pages after the change. The
`exchangeSerializerSkippedBlocks` operator metric counts the parts sent without
trying. The property only changes the writer, so nodes with different settings
can exchange data.

## `exchange.client-threads`

- **Type:** {ref}`prop-type-integer`
- **Minimum value:** `1`
- **Default value:** `25`

Number of threads used by exchange clients to fetch data from other Trino
nodes. A higher value can improve performance for large clusters or clusters
with very high concurrency, but excessively high values may cause a drop
in performance due to context switches and additional memory usage.

## `exchange.concurrent-request-multiplier`

- **Type:** {ref}`prop-type-integer`
- **Minimum value:** `1`
- **Default value:** `3`

Multiplier determining the number of concurrent requests relative to
available buffer memory. The maximum number of requests is determined
using a heuristic of the number of clients that can fit into available
buffer space, based on average buffer usage per request times this
multiplier. For example, with an `exchange.max-buffer-size` of `32 MB`
and `20 MB` already used and average size per request being `2MB`,
the maximum number of clients is
`multiplier * ((32MB - 20MB) / 2MB) = multiplier * 6`. Tuning this
value adjusts the heuristic, which may increase concurrency and improve
network utilization.

(prop-exchange-compression-codec)=
## `exchange.compression-codec`

- **Type:** {ref}`prop-type-string`
- **Allowed values:** `NONE`, `LZ4`, `ZSTD`
- **Default value:** `NONE`

The compression codec to use for [](file-compression) when exchanging data
between nodes and the exchange storage with [](/admin/fault-tolerant-execution)
mode. When [](prop-exchange-packed-block-encodings-enabled) is `true`, `NONE`
and `LZ4` compress compressible blocks individually with LZ4, and `LZ4` also
compresses the parts of the page that the packed block encodings do not
handle, such as columns with default encodings.

## `exchange.data-integrity-verification`

- **Type:** {ref}`prop-type-string`
- **Allowed values:** `NONE`, `ABORT`, `RETRY`
- **Default value:** `ABORT` (`NONE` when [internal TLS](internal-tls) is enabled)

Configure the resulting behavior of data integrity issues. By default,
`ABORT` causes queries to be aborted when data integrity issues are
detected as part of the built-in verification. Setting the property to
`NONE` disables the verification. `RETRY` causes the data exchange to be
repeated when integrity issues are detected. When [internal TLS](internal-tls)
(`internal-communication.https.required`) is enabled, this property defaults to
`NONE` because TLS already provides transport-level integrity verification; set
it explicitly to `ABORT` or `RETRY` to keep application-level checksums enabled.
Same-node pipelined exchanges that bypass HTTP also bypass this checksum
verification.

## `exchange.local-bypass-enabled`

- **Type:** {ref}`prop-type-boolean`
- **Default value:** `true`

Bypass HTTP transport for pipelined exchanges between tasks running on the
same node, pulling serialized pages directly from the local output buffer.

## `exchange.max-buffer-size`

- **Type:** {ref}`prop-type-data-size`
- **Default value:** `32MB`

Size of buffer in the exchange client that holds data fetched from other
nodes before it is processed. A larger buffer can increase network
throughput for larger clusters, and thus decrease query processing time,
but reduces the amount of memory available for other usages.

## `exchange.max-response-size`

- **Type:** {ref}`prop-type-data-size`
- **Minimum value:** `1MB`
- **Default value:** `16MB`

Maximum size of a response returned from an exchange request. The response
is placed in the exchange client buffer, which is shared across all
concurrent requests for the exchange.

Increasing the value may improve network throughput, if there is high
latency. Decreasing the value may improve query performance for large
clusters as it reduces skew, due to the exchange client buffer holding
responses for more tasks, rather than hold more data from fewer tasks.

(prop-exchange-packed-block-encodings-enabled)=
## `exchange.packed-block-encodings.enabled`

- **Type:** {ref}`prop-type-boolean`
- **Default value:** `false`, or `true` when the experimental V2 execution engine
  is enabled
- **Session property:** `exchange_packed_block_encodings_enabled`

Serialize exchange data with packed block encodings, which bit-pack integers,
lengths, and dictionary ids. With [](prop-exchange-compression-codec) set to
`NONE` or `LZ4`, compressible text and numbers that do not pack, such as
`DOUBLE` values, are compressed with LZ4 block by block. With `LZ4`, the parts of
the page the packed block encodings do not handle, such as small blocks and
types without a packed encoding, are also compressed with LZ4. With `ZSTD`,
per-block LZ4 is disabled and the page is compressed with ZSTD instead. Nodes
with different `exchange.packed-block-encodings.enabled` settings can exchange
data as long as they use the same compression codec, because every node reads
both the packed and the default encodings. When upgrading from a release without
packed block encodings, enable the property only after every node runs a release
that reads them. If the experimental V2 execution engine is enabled during the
upgrade, set the property to `false` until then.

## `exchange.protocol`

- **Type:** {ref}`prop-type-string`
- **Allowed values:** `PULL`, `STREAM`
- **Default value:** `PULL`

Protocol the exchange client uses to transfer data from other nodes. `PULL`
fetches the data with one request after another. `STREAM` receives the data
over one long-lived request per source task, and sends the source task credit
for the data it can accept, so the data in flight and buffered never exceeds
`exchange.max-buffer-size` by more than one page. With `retry-policy` set to
`QUERY`, the credit bounds only the data in flight, and
[](prop-resource-exchange-deduplication-buffer-size) bounds the buffered data.
`STREAM` requires HTTP/2 on the exchange HTTP client (enabled by default
through `internal-communication.http2.enabled`), and the exchange client uses
`PULL` when HTTP/2 is disabled. `exchange.concurrent-request-multiplier`,
`exchange.max-response-size` and `exchange.local-bypass-enabled` apply only to
`PULL`, so with `STREAM` exchanges between tasks on the same node also use HTTP.
When upgrading from a release without `STREAM`, set the property to `STREAM`
only after every node runs a release that supports it. A node of an older
release has no stream endpoint, and a query that streams from it fails without
a retry or a fallback to `PULL`.

## `sink.max-buffer-size`

- **Type:** {ref}`prop-type-data-size`
- **Default value:** `32MB`

Output buffer size for task data that is waiting to be pulled by upstream
tasks. If the task output is hash partitioned, then the buffer is
shared across all the partitioned consumers. Increasing this value may
improve network throughput for data transferred between stages, if the
network has high latency, or if there are many nodes in the cluster.

## `sink.max-broadcast-buffer-size`

- **Type** `data size`
- **Default value:** `200MB`

Broadcast output buffer size for task data that is waiting to be pulled by
upstream tasks. The broadcast buffer is used to store and transfer build side
data for replicated joins. If the buffer is too small, it prevents scaling of
join probe side tasks, when new nodes are added to the cluster.

## `spillable-output-buffer.enabled`

- **Type:** {ref}`prop-type-boolean`
- **Default value:** `true`

Spill the output of a task to disk when several consumers, such as the build and
the probe side of a join, read the same output and one of them falls behind. Such
consumers may wait for each other, so the task cannot wait for the slowest one.
Without spilling, the task keeps all output that is not read yet in memory.

Output with several consumers is spilled when it exceeds `sink.max-buffer-size`,
and also when the node runs out of memory. This includes broadcast output, to
which `sink.max-broadcast-buffer-size` does not apply in this case. Output with
a single consumer is never spilled.

This requires at least one directory in `spiller-spill-path`, as described in
{doc}`properties-spilling`, or [](spill-object-storage). It does not depend on
`spill-enabled`, and the spilled output is always encrypted.

Output on local disk counts against `max-spill-per-node` and
`query-max-spill-per-node`. Without object storage, the query fails when it has to
spill more output than these limits or the disks allow. With object storage, that
output goes to object storage instead, where it counts against
`max-remote-spill-per-node` and `query-max-remote-spill-per-node`. The query then
fails when the output would exceed one of these limits too.

## `spillable-output-buffer.max-in-flight-spill-size`

- **Type:** {ref}`prop-type-data-size`
- **Minimum value:** `1MB`
- **Default value:** `64MB`

Amount of output that a task may be writing to disk before it has to wait. The
task waits while at least this much output is being written.

## `spillable-output-buffer.target-segment-size`

- **Type:** {ref}`prop-type-data-size`
- **Minimum value:** `1MB`
- **Default value:** `16MB`

Target size of the segments in which a task spills its output. This is limited
to half of `sink.max-buffer-size`. Larger segments cause fewer writes, but keep
disk space in use for longer, because a segment is deleted only when all
consumers have read all of it.
