# Client protocol properties

The following sections provide a reference for all properties related to the
[client protocol](/client/client-protocol). 

(prop-protocol-spooling)=
## Spooling protocol properties

The following properties are related to the [](protocol-spooling).

### `protocol.spooling.enabled`

- **Type:** [](prop-type-boolean)
- **Default value:** `true`
- **Session property:** `spooling_enabled`

Enable the support for the client [](protocol-spooling). The protocol is used if
client drivers and applications request usage, otherwise the direct protocol is
used automatically.

### `protocol.spooling.shared-secret-key`

- **Type:** [](prop-type-string)

A required 256 bit, base64-encoded secret key used to secure spooled metadata
exchanged with the client. Create a suitable value with the following command:

```shell
openssl rand -base64 32
```

### `protocol.spooling.retrieval-mode`

- **Type:** [](prop-type-string)
- **Default value:** `STORAGE`

Determines how the client retrieves the segment. Following are possible values:

* `STORAGE` - client accesses the storage directly with the pre-signed URI. Uses
  one client HTTP request per data segment. 
* `COORDINATOR_STORAGE_REDIRECT` - client first accesses the coordinator, which
  redirects the client to the storage with the pre-signed URI. Uses two client
  HTTP requests per data segment.
* `COORDINATOR_PROXY` - client accesses the coordinator and gets data segment
  through it. Uses one client HTTP request per data segment, but requires a
  coordinator HTTP request to the storage.
* `WORKER_PROXY` - client accesses the coordinator, which redirects to an
  available worker node. It fetches the data from the storage and provides it
  to the client. Uses two client HTTP requests, and requires a worker request to
  the storage.

The JDBC driver and the CLI make further requests for a segment when they retry
a failed download or resume an interrupted one.

The JDBC driver and the CLI verify the TLS certificate of every host other than
the host in the connection URL that they download segments from, also when the
connection URL uses `http`. `SSLVerification=NONE` turns this off, but it
requires TLS, so it cannot be used with an `http` connection URL. For segment
downloads, the `SSLVerification=CA`, `hostnameInCertificate` and certificate
common name relaxations of these clients apply only to the host in the
connection URL, which can be a load balancer. With `STORAGE` and
`COORDINATOR_STORAGE_REDIRECT`, the object storage endpoint must present a
certificate that the client trusts and that names its hostname in a subject
alternative name. With `WORKER_PROXY`, clients are redirected to the internal
address of each worker, so each worker certificate must be trusted by the
client and name that address in a subject alternative name.

### `protocol.spooling.encoding.json.enabled`

- **Type:** [](prop-type-boolean)
- **Default value:** `true`

Activate support for using uncompressed JSON encoding for spooled segments.

### `protocol.spooling.encoding.json+zstd.enabled`

- **Type:** [](prop-type-boolean)
- **Default value:** `true`

Activate support for using JSON encoding with Zstandard compression for spooled
segments.

### `protocol.spooling.encoding.json+lz4.enabled`

- **Type:** [](prop-type-boolean)
- **Default value:** `true`

Activate support for using JSON encoding with LZ4 compression for spooled
segments.

### `protocol.spooling.encoding.arrow.enabled`

- **Type:** [](prop-type-boolean)
- **Default value:** `false`

Activate support for using uncompressed [Apache Arrow](https://arrow.apache.org/)
IPC stream encoding for spooled segments. Each segment is a single Arrow IPC
stream. Queries that return types without an equivalent Arrow type, such as
`TIME WITH TIME ZONE`, `IPADDRESS`, or timestamps with precision greater than 9,
fail with this encoding.

### `protocol.spooling.encoding.arrow+zstd.enabled`

- **Type:** [](prop-type-boolean)
- **Default value:** `false`

Activate support for using Arrow encoding with Zstandard compression for
spooled segments.

### `protocol.spooling.encoding.arrow+lz4.enabled`

- **Type:** [](prop-type-boolean)
- **Default value:** `false`

Activate support for using Arrow encoding with LZ4 compression for spooled
segments.

### `protocol.spooling.encoding.compression.threshold`

- **Type:** [](prop-type-data-size)
- **Default value:** `8kB`
- **Minimum value:** `1kB`
- **Maximum value:** `4MB`

Threshold for enabling compression with larger segments.

### `protocol.spooling.initial-segment-size`

- **Type:** [](prop-type-data-size)
- **Default value:** `8MB`
- **Minimum value:** `1kB`
- **Maximum value:** `128MB`
- **Session property:** `spooling_initial_segment_size`

Initial size of the spooled segments.

### `protocol.spooling.max-segment-size`

- **Type:** [](prop-type-data-size)
- **Default value:** `16MB`
- **Minimum value:** `1kB`
- **Maximum value:** `128MB`
- **Session property:** `spooling_max_segment_size`

Maximum size for each spooled segment.

### `protocol.spooling.inlining.enabled`

- **Type:** [](prop-type-boolean)
- **Default value:** `true`
- **Session property:** `spooling_inlining_enabled`

Allow spooled protocol to inline initial rows to decrease time to return the
first row.

### `protocol.spooling.inlining.max-rows`

- **Type:** [](prop-type-integer)
- **Default value:** `50000`
- **Minimum value:** `1`
- **Maximum value:** `1000000`
- **Session property:** `spooling_inlining_max_rows`

Maximum number of rows to inline per worker.

### `protocol.spooling.inlining.max-size`

- **Type:** [](prop-type-data-size)
- **Default value:** `3MB`
- **Minimum value:** `1kB`
- **Maximum value:** `3MB`
- **Session property:** `spooling_inlining_max_size`

Maximum size of rows to inline per worker. Sessions inherit the configured
value, while explicitly setting `spooling_inlining_max_size` is limited to
`1MB`.

(prop-spooling-file-system)=
## Spooling file system properties

The following properties are used to configure the object storage used with the
[](protocol-spooling).

### `fs.azure.enabled`

- **Type:** [](prop-type-boolean)
- **Default value:** `false`

Activate [](/object-storage/file-system-azure) for spooling segments. 

### `fs.s3.enabled`

- **Type:** [](prop-type-boolean)
- **Default value:** `false`

Activate [](/object-storage/file-system-s3) for spooling segments. 

### `fs.gcs.enabled`

- **Type:** [](prop-type-boolean)
- **Default value:** `false`

Activate [](/object-storage/file-system-gcs) for spooling segments. 

### `fs.location`

- **Type:** [](prop-type-string)

The object storage location to use for spooling segments. Must be accessible by
the coordinator and all workers. With the `protocol.spooling.retrieval-mode`
retrieval modes `STORAGE` and `COORDINATOR_STORAGE_REDIRECT` the location must
also be accessible by all clients. Valid location values vary by object storage
type, and follow these patterns:

Examples:

* **S3:** `s3://my-spooling-bucket/my-segments/`
* **Azure Storage:** `abfss://my-spooling-container@account.dfs.core.windows.net/my-segments/`
* **Google Cloud Storage:** `gs://my-spooling-bucket/my-segments/`

:::{note}
For Azure Storage, use the ABFS format with hierarchical namespace enabled. 
The legacy WASB format (`wasbs://` or `wasb://`) is also supported but deprecated.
:::

:::{caution}
The specified object storage location must not be used for spooling for another
Trino cluster or any object storage catalog. When using the same object storage
for multiple services, you must use separate locations for each one. For
example:

* `s3://my-spooling-bucket/my-segments/cluster1-spooling/`
* `s3://my-spooling-bucket/my-segments/cluster2-spooling/`
* `s3://my-spooling-bucket/my-segments/iceberg-catalog/`
:::

### `fs.segment.ttl`

- **Type:** [](prop-type-duration)
- **Default value:** `12h`

Maximum available time for the client to retrieve spooled segment before it
expires and is pruned.

### `fs.segment.direct.ttl`

- **Type:** [](prop-type-duration)
- **Default value:** `1h`

Maximum available time for the client to retrieve spooled segment using the
pre-signed URI.

(prop-spooling-presigned-uri-lifetime)=
### `s3.presigned-uri.lifetime-validation.enabled`

- **Type:** [](prop-type-boolean)
- **Default value:** `false`

Applies when [](/object-storage/file-system-s3) is activated with
`fs.s3.enabled`. This is an S3 file system property, configured alongside the
other `s3.*` properties.

S3 presigned URIs signed with temporary credentials stop working when those
credentials expire, even if the URI specifies a later expiration time. With this
property enabled, Trino refreshes the signing credentials when needed, and fails
signing rather than return a URI that expires early. Session tokens without a
known expiration time, such as those supplied through extra credentials, cannot
be used for presigning.

Validation requires `s3.auth-type=IAM_ROLE`, `s3.auth-type=WEB_IDENTITY`, or
static credentials set with `s3.aws-access-key` and `s3.aws-secret-key`. With
`IAM_ROLE` or `WEB_IDENTITY`, `s3.role-session-duration` must exceed
`fs.segment.direct.ttl` by at least 5 minutes. Both default to `1h`.
Configurations that don't meet these requirements fail at startup.
Alternatively, use the `COORDINATOR_PROXY` or `WORKER_PROXY` value of
`protocol.spooling.retrieval-mode`, which does not use presigned URIs, and
keep this property disabled.

By default, Trino signs with credentials derived from the S3 file system
configuration. With this property enabled, it uses the S3 client's credentials.

Credential revocation or permission changes can still invalidate a URI
before its expiration.

### `fs.segment.encryption`

- **Type:** [](prop-type-boolean)
- **Default value:** `true`

Encrypt segments with ephemeral keys using Server-Side Encryption with Customer
key (SSE-C).

### `fs.segment.explicit-ack`

- **Type:** [](prop-type-boolean)
- **Default value:** `true`

Activate asynchronous batched deletion of segments on client acknowledgment of
a successful read of each segment.

### `fs.segment.explicit-ack.max-pending`

- **Type:** [](prop-type-integer)
- **Minimum value:** `1`
- **Maximum value:** `1000000`
- **Default value:** `65536`

Maximum number of acknowledged segments buffered for asynchronous deletion.
Acknowledgments received when the buffer is full, batches that fail to delete,
and entries still queued at shutdown are dropped and only cleaned up by
periodic TTL pruning when `fs.segment.pruning.enabled` is enabled. When
pruning is disabled, those segments remain in storage until a bucket lifecycle
rule removes them.

### `fs.segment.explicit-ack.threads`

- **Type:** [](prop-type-integer)
- **Minimum value:** `1`
- **Maximum value:** `1024`
- **Default value:** `4`

Number of background threads used to delete acknowledged segment batches. On
Azure, each worker deletes its batch one file at a time and stops at the first
failure, so increasing this value directly affects maximum acknowledgment
deletion throughput there.

### `fs.segment.pruning.enabled`

- **Type:** [](prop-type-boolean)
- **Default value:** `true`

Activate periodic pruning of expired segments.

### `fs.segment.pruning.interval`

- **Type:** [](prop-type-duration)
- **Default value:** `5m`

Interval to prune expired segments.

### `fs.segment.pruning.batch-size`

- **Type:** [](prop-type-integer)
- **Minimum value:** `1`
- **Default value:** `1000`

Number of expired segments to prune as a single batch operation.

### `fs.segment.pruning.threads`

- **Type:** [](prop-type-integer)
- **Minimum value:** `1`
- **Maximum value:** `1024`
- **Default value:** `8`

Number of threads used for each of the pruner's listing and delete pools, so
the pruner can use up to twice this many threads. Listing runs in parallel only
when using the `PARTITIONED` layout.

(prop-protocol-shared)=
## Shared protocol properties

The following properties are related to the [](protocol-spooling) and the
[](protocol-direct), formerly named the V1 protocol.

### `protocol.v1.prepared-statement-compression.length-threshold`

- **Type:** [](prop-type-integer)
- **Default value:** `2048`

Prepared statements that are submitted to Trino for processing, and are longer
than the value of this property, are compressed for transport via the HTTP
header to improve handling, and to avoid failures due to hitting HTTP header
size limits.

### `protocol.v1.prepared-statement-compression.min-gain`

- **Type:** [](prop-type-integer)
- **Default value:** `512`

Prepared statement compression is not applied if the size gain is less than the
configured value. Smaller statements do not benefit from compression, and are
left uncompressed.
