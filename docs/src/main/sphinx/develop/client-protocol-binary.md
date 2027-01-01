# Result streams and binary encodings

The [Trino client REST API](/develop/client-protocol) returns rows as JSON, and
a client sends one request after another until it has the whole result. This
document specifies two additions to the API that a client can use together or
separately:

- A [result stream](result-stream-flow) returns the whole result of a query in
  the response to the request that submits the query.
- The [columnar encoding](columnar-encoding) and the [Arrow
  encoding](arrow-results) are binary encodings of the rows. They are available
  in result streams and with the [spooling protocol](spooling-protocol-flow).

Both are optional. A client has to ask for them, and the server responds to all
other clients as before.

In this document, all numbers in binary data are little-endian. `int8`, `int16`,
`int32`, and `int64` are signed integers.

(result-stream-negotiation)=
## Negotiation

### Supporting servers with and without result streams

A client can support all servers without knowing their version, and without an
extra request to find out what they support. The first request of a query
negotiates the protocol:

1. Send the `POST` to `/v1/statement` with an `Accept` header that prefers a
   result stream, and also accepts JSON:

   ```text
   POST /v1/statement HTTP/1.1
   Accept: application/x-trino-result-stream;version=1;compression=lz4;ack=true, application/json;q=0.5
   X-Trino-User: alice
   X-Trino-Statement-Key: 5f0c2c3e-6f0f-4c55-9f0a-0f6d3c1f7c11
   ```

2. Inspect the `Content-Type` of the response:

   - With `application/x-trino-result-stream`, read the body as a [result
     stream](result-stream-flow).
   - With `application/json`, the server does not support result streams, the
     version, or the encoding. The body is the first `QueryResults` document of
     the [Trino client REST API](/develop/client-protocol). Process it, and send
     `GET` requests to the `nextUri` until there is none.

The JSON response is already the first response for the query, so a client that
falls back to JSON does not send the statement again. Servers ignore headers
that they do not support, such as `X-Trino-Statement-Key`.

Always include `application/json` in the `Accept` header. A server without
support for result streams rejects a request that does not accept JSON. Send the
same `Accept` header with each `GET` to a `nextUri`, and inspect the
`Content-Type` of each response in the same way.

Existing clients do not change. A client that does not name
`application/x-trino-result-stream` always gets JSON, including one that accepts
any media type with `*/*`.

### Requesting a result stream

The media type `application/x-trino-result-stream` has the following parameters:

:::{list-table} Parameters of the media type
:widths: 20, 80
:header-rows: 1

* - Parameter
  - Description
* - `version`
  - Required. The version of the stream format, which is `1`.
* - `encoding`
  - Encoding of the rows, either `columnar`, which is the default, or `arrow`.
* - `compression`
  - Compression of the rows, either `none`, which is the default, `lz4`, or
    `zstd`. The server does not compress rows if it does not know the value.
* - `ack`
  - Set to `true` if the client sends
    [acknowledgements](result-stream-acknowledgements).
:::

All other [](client-request-headers) have the same meaning as for a JSON
response. A failure before the stream starts, such as failed authentication, has
the same HTTP status as for a JSON response.

### Repeating the request

The request submits the query immediately, while the JSON protocol waits for the
first `GET` to the `nextUri`. To make it safe to send the request again when the
response is lost, add the `X-Trino-Statement-Key` header with a unique value,
such as a UUID. The server starts one query for each combination of user and
key, and a repeated request returns the result stream of that query from its
start. Use a new key for each statement, and use the same key only to repeat a
request. A server that does not support the header also does not submit the
query before the first `GET`, so it is safe to repeat the request in any case.

### Response headers

The response has the ID of the query in the `X-Trino-Query-Id` header. A proxy
can use it to route later requests for the query without reading the stream.

Proxies must forward parts of the response as they arrive, and must allow the
response to take as long as the query. The `X-Accel-Buffering: no` response
header requests this from proxies that support it. The response has no HTTP
content encoding, because the rows are already compressed.

### Requesting binary encodings with the spooling protocol

A client asks for a binary encoding of spooled segments with the
`X-Trino-Query-Data-Encoding` header, as described in
[](spooling-protocol-flow). The encodings are `columnar`, `columnar+lz4`,
`columnar+zstd`, `arrow`, `arrow+lz4`, and `arrow+zstd`. List a JSON encoding
after them for servers that do not support them:

```text
X-Trino-Query-Data-Encoding: columnar+zstd,json+zstd,json
```

A client can send this header together with the `Accept` header for a result
stream. If the server uses the spooling protocol for the query, the stream has
the segments instead of the rows, and the client retrieves them as usual.

(result-stream-flow)=
## Result stream format

A result stream is the four bytes `TRS1`, followed by frames. Each frame is a
header of 16 bytes, followed by a payload:

:::{list-table} Frame header
:widths: 15, 25, 15, 45
:header-rows: 1

* - Offset
  - Field
  - Type
  - Description
* - 0
  - `type`
  - `int8`
  - Type of the frame
* - 1
  - `compression`
  - `int8`
  - `0` for none, `1` for LZ4, or `2` for Zstandard
* - 2
  - Reserved
  - `int16`
  - `0`. Ignored by the client.
* - 4
  - `payloadSize`
  - `int32`
  - Number of bytes that follow the header
* - 8
  - `uncompressedSize`
  - `int32`
  - Number of bytes of the payload after decompression
* - 12
  - `rows`
  - `int32`
  - Number of rows in the payload. `0` for frames without rows.
:::

:::{list-table} Frame types
:widths: 10, 20, 70
:header-rows: 1

* - Type
  - Name
  - Payload
* - `0`
  - `PADDING`
  - Any bytes. The client skips them.
* - `1`
  - `ROWS`
  - Rows in the negotiated encoding
* - `2`
  - `HEADERS`
  - JSON object of [](client-response-headers), with the name of each header and
    a list of its values
* - `3`
  - `RESULT`
  - JSON document of type `QueryResults`
:::

Only `ROWS` frames can be compressed. LZ4 is the block format without a frame
around it, and Zstandard is a regular Zstandard frame. The server can send any
`ROWS` frame without compression, for example if it is small.

A client fails if it does not know the type or the compression of a frame.

### Messages

Frames form messages. A message is the equivalent of one response of the JSON
protocol, and has these frames in this order:

1. An optional `ROWS` frame
2. An optional `HEADERS` frame, with the headers that a JSON response has
3. A `RESULT` frame, which ends the message

`PADDING` frames can be anywhere between these frames.

The `RESULT` frame has the metadata, statistics, warnings, and the `nextUri`.
Its `data` is not present, except for the object with the segments if the query
uses the spooling protocol. The `columns` are required to decode `ROWS` frames
with the columnar encoding. They are in the `RESULT` frame of the same message,
so read the whole message before decoding the rows.

The following stream is the result of a small query:

```text
TRS1
ROWS     rows=3      <rows>
RESULT   {"id": "...", "columns": [...], "nextUri": "https://.../2", "stats": {...}}
PADDING  <bytes>
RESULT   {"id": "...", "columns": [...], "stats": {...}}
```

The number of messages, and how rows are divided among them, is not significant.
A message without rows is a status of the query. The server sends one about
every second while there are no rows.

### End of the stream and errors

There are no separate frames for the end of the stream and for errors:

- The last message of a query is the first one with a `RESULT` without a
  `nextUri`.
- The query failed if that `RESULT` has an `error`. The HTTP status is `200`,
  because the response starts before the query ends. The client can have rows
  from earlier messages at this point.
- If the stream ends after a complete message that has a `nextUri`, the result
  continues at that URI. This is the case if another coordinator executes the
  query.
- If the stream ends anywhere else, the connection is lost.

Send a `DELETE` to the latest `nextUri` to cancel the query. Closing the
connection does not cancel it immediately, because the client can continue the
stream. The server abandons the query if the client does not do so.

(result-stream-resume)=
### Continuing a stream

The `nextUri` of a message is the URI of the next message. To continue after the
stream ends without the last message, send a `GET` to the latest `nextUri` with
the same `Accept` header as in the first request. The response is a new result
stream that starts with the next message. If the client has no message yet, it
repeats the `POST`.

A client must not use the rows of a `ROWS` frame before it has the `RESULT`
frame of the same message. If the connection is lost between them, discard the
rows, because the server sends the message again.

The server keeps messages in memory to send them again. This replay window
depends on whether the client sends
[acknowledgements](result-stream-acknowledgements):

:::{list-table} Replay window
:widths: 30, 35, 35
:header-rows: 1

* -
  - With `ack=true`
  - Without `ack=true`
* - Messages kept
  - All messages that are not acknowledged
  - The latest 16 MB of messages
* - Slow client
  - The server pauses at 16 MB until the next acknowledgement
  - The server sends rows as fast as the connection allows
* - Kept after the last message
  - Until acknowledged, or for the `query.client.timeout`
  - One minute
* - Signs that the client is active
  - Requests from the client
  - Requests from the client, and an open stream
:::

The server responds with HTTP status `410` if the message is no longer
available, and with `404` if the query or the message does not exist. The client
can not continue after either of them.

(result-stream-acknowledgements)=
## Acknowledgements

With `ack=true`, the client tells the server which messages it has, while it
reads the stream. The server can then free these messages, slow down for a
client that does not keep up, and detect that a client is gone.

To acknowledge a message and all messages before it, send a `POST` without a
body to the URI of the message followed by `/ack`:

```text
POST /v1/statement/executing/{queryId}/{slug}/{token}/ack
```

The URI of a message is the `nextUri` of the message before it, which can also
start with `/v1/statement/queued/`. The first message of a `POST` to
`/v1/statement` has no known URI. It is acknowledged together with the second
message. Append `/ack` to the path of the URI, and do not change the rest.

The response has the HTTP status `204` and no content. An acknowledgement does
not need credentials, like other requests to a `nextUri`.

Send acknowledgements without waiting for the response, and continue to read the
stream. With HTTP/2, they use the connection of the stream. With HTTP/1.1, they
need a second connection. Send one:

- after receiving about 4 MB since the last one
- after about two seconds since the last one, whenever anything arrives,
  including `PADDING` frames
- after the last message

Do not repeat an acknowledgement that failed, because the next one includes it.
One request at a time is enough.

### Backpressure

The server stops reading rows from the query while it keeps 16 MB or more of
messages that are not acknowledged. The query then waits in the same way as for
a slow client of the JSON protocol. The server sends an empty `PADDING` frame
every second, which keeps the connection open and gives the client a reason to
send the acknowledgement. It continues with the next message after that.

A single message can be larger than 16 MB. The server always sends a second
message, because the client needs the `nextUri` of the first one to acknowledge
anything.

### Detecting inactive clients

Only requests from the client, such as acknowledgements, show the server that
the client is active. Data that the server can write to the connection does not,
because a proxy can accept it for a client that no longer exists. The server
abandons the query if there is no request for the
[`query.client.timeout`](/admin/properties-query-management).

A client that stops reading the stream for a long time, for example while an
application processes rows, must continue to send requests. Repeat the latest
acknowledgement, or send a `HEAD` request to the latest `nextUri`.

(columnar-encoding)=
## Columnar encoding

The `columnar` encoding has the values of each column next to each other, in a
layout close to the memory of the server. The names and types of the columns are
not part of it. They are in the `columns` of the `QueryResults`.

The payload of a `ROWS` frame, and each segment of the spooling protocol, is a
sequence of batches that continues until the end of the data:

```text
batch  := rowCount:int32 columnCount:int32 vector{columnCount}
vector := encoding:int8 flags:int8 reserved:int16 size:int32 [validity] body
```

Each header, bitmap, and buffer starts at a multiple of eight bytes from the
start of the payload. The bytes between them are padding with unspecified
values.

With `columnar+lz4` and `columnar+zstd`, a whole segment is compressed in the
same way as with `json+lz4` and `json+zstd`. A segment is only compressed if its
metadata has an `uncompressedSize`.

### Null values

If the lowest bit of `flags` is set, a validity bitmap follows the vector
header. It has one bit for each position, starting with the lowest bit of the
first byte. A set bit means that the value is not null. The bitmap has
`(positions + 7) / 8` bytes.

Without the bitmap, no value is null. Null positions still take up space in
vectors with a fixed width, and in the fields of a row. Their values are
unspecified.

### Vector encodings

A vector has a number of positions, which is the `rowCount` for the vector of a
column. The `size` is `0` for the encodings that do not use it.

:::{list-table} Vector encodings
:widths: 10, 20, 70
:header-rows: 1

* - Number
  - Name
  - Body
* - `1`
  - `BITS`
  - One bit for each position, starting with the lowest bit of the first byte
* - `2`
  - `INT8`
  - `int8` for each position
* - `3`
  - `INT16`
  - `int16` for each position
* - `4`
  - `INT32`
  - `int32` for each position
* - `5`
  - `INT64`
  - `int64` for each position
* - `6`
  - `FLOAT32`
  - IEEE 754 single-precision number for each position
* - `7`
  - `FLOAT64`
  - IEEE 754 double-precision number for each position
* - `8`
  - `INT128`
  - Signed integer with 128 bits in two's complement for each position
* - `9`
  - `BYTES16`
  - 16 bytes for each position
* - `10`
  - `BYTES`
  - Offsets, then a buffer of `size` bytes
* - `11`
  - `ARRAY`
  - Offsets, then a vector with `size` positions for the elements
* - `12`
  - `MAP`
  - Offsets, then a vector with `size` positions for the keys, and another one
    for the values
* - `13`
  - `ROW`
  - `size` vectors, one for each field, with the same positions as the row
* - `14`
  - `DICTIONARY`
  - `int32` index for each position, then a vector with `size` positions for the
    values
* - `15`
  - `CONSTANT`
  - A vector with one position. All positions have its value.
* - `16`
  - `JSON`
  - JSON array of `size` bytes, with a value for each position
:::

Offsets are a buffer of `positions + 1` `int32` numbers, which starts with `0`.
The value at a position starts at the offset with the same index, and ends
before the next offset.

`DICTIONARY`, `CONSTANT`, and `JSON` vectors never have a validity bitmap. Null
values are in the vector with the values, or in the JSON array.

`DICTIONARY` and `CONSTANT` can be used for a vector of any type, including the
elements of arrays and maps, and the fields of rows. The encoding can be
different in each batch.

### Types

:::{list-table} Encoding of types
:widths: 35, 65
:header-rows: 1

* - Trino type
  - Encoding
* - `BOOLEAN`
  - `BITS`
* - `TINYINT`, `SMALLINT`, `INTEGER`, `BIGINT`
  - `INT8`, `INT16`, `INT32`, `INT64`
* - `REAL`, `DOUBLE`
  - `FLOAT32`, `FLOAT64`
* - `DECIMAL`
  - `INT64` up to a precision of 18, and `INT128` above. The value is unscaled.
* - `VARCHAR`
  - `BYTES` in UTF-8
* - `CHAR`
  - `BYTES` in UTF-8, padded with spaces to the length of the type
* - `VARBINARY`
  - `BYTES`
* - `JSON`
  - `BYTES` with the JSON text in UTF-8
* - `UUID`
  - `BYTES16`, in the order of the text representation
* - `DATE`
  - `INT32` with the days since 1970-01-01
* - `TIME`
  - `INT64` with the picoseconds since midnight
* - `TIMESTAMP` up to a precision of 6
  - `INT64` with the microseconds since 1970-01-01 00:00:00
* - `TIMESTAMP` with a precision above 6
  - `ROW` with two fields: `INT64` with the microseconds since 1970-01-01
    00:00:00, and `INT32` with the picoseconds within the microsecond
* - `TIMESTAMP WITH TIME ZONE`
  - `ROW` with three or four fields: `INT64` with the milliseconds since
    1970-01-01 00:00:00 UTC, `INT32` with the offset of the time zone from UTC
    in seconds, and `BYTES` with the name of the time zone. With a precision
    above 3, the fourth field is `INT32` with the picoseconds within the
    millisecond.
* - `VARIANT`
  - `ROW` with two `BYTES` fields, the metadata and the value in the [Parquet
    variant
    encoding](https://parquet.apache.org/docs/file-format/types/variantencoding/)
* - `ARRAY`, `ROW`
  - `ARRAY`, `ROW`
* - `MAP`
  - `MAP` if the keys are `BOOLEAN`, `TINYINT`, `SMALLINT`, `INTEGER`, `BIGINT`,
    `REAL`, `DOUBLE`, `DECIMAL`, `VARCHAR`, `CHAR`, `VARBINARY`, `DATE`, or
    `UUID`, and `JSON` otherwise
* - All other types
  - `JSON`
:::

A `JSON` vector has the values as the `data` of a JSON response has them. This
also applies to types that depend on the `X-Trino-Client-Capabilities` request
header:

- `TIME`, `TIMESTAMP`, and `TIMESTAMP WITH TIME ZONE` are `JSON` without the
  `PARAMETRIC_DATETIME` capability.
- `VARIANT` is `JSON` without the `VARIANT_BINARY` capability.

A client must therefore be able to read a `JSON` vector for every type,
including the types of elements and fields.

### Example

The following bytes are a batch with three rows and an `INTEGER` column with the
values `1`, `NULL`, and `3`:

```text
03 00 00 00  01 00 00 00    rowCount=3 columnCount=1
04 01 00 00  00 00 00 00    encoding=INT32 flags=1 size=0
05 00 00 00  00 00 00 00    validity 101, padding
01 00 00 00  00 00 00 00    1, unspecified
03 00 00 00  00 00 00 00    3, padding
```

(arrow-results)=
## Arrow encoding

The `arrow` encoding is the [Arrow IPC streaming
format](https://arrow.apache.org/docs/format/Columnar.html#ipc-streaming-format),
which Arrow libraries can read without any knowledge of Trino.

### Framing

Each payload of a `ROWS` frame, and each segment of the spooling protocol, is a
complete Arrow IPC stream with these parts:

1. A schema message
2. Any number of record batch messages
3. The end-of-stream marker

The schema is the same in all of them. Dictionary batches are not used. The
following Python code reads a payload:

```python
table = pyarrow.ipc.open_stream(payload).read_all()
```

If a query with columns returns no rows, the last message of a result stream has
a `ROWS` frame with the schema and no record batches. With the spooling
protocol, a result without rows has no segments.

The compression is the [buffer
compression](https://arrow.apache.org/docs/format/Columnar.html#compression) of
the Arrow format, with LZ4 frames or Zstandard. An Arrow library decompresses
the buffers while it reads the data. The `compression` of the `ROWS` frame is
therefore always `0`, and a segment with `arrow+lz4` or `arrow+zstd` has no
`uncompressedSize`.

### Arrow types

Types that Arrow does not have are [canonical extension
types](https://arrow.apache.org/docs/format/CanonicalExtensions.html), or the
[GeoArrow](https://geoarrow.org/extension-types) type `geoarrow.wkb`. A library
that does not know an extension type returns the values in their storage type.

:::{list-table} Arrow types
:widths: 35, 65
:header-rows: 1

* - Trino type
  - Arrow type
* - `BOOLEAN`
  - `bool`
* - `TINYINT`, `SMALLINT`, `INTEGER`, `BIGINT`
  - `int8`, `int16`, `int32`, `int64`
* - `REAL`, `DOUBLE`
  - `float32`, `float64`
* - `DECIMAL`
  - `decimal128` with the same precision and scale
* - `VARCHAR`
  - `utf8`
* - `CHAR`
  - `utf8`, padded with spaces to the length of the type
* - `VARBINARY`
  - `binary`
* - `DATE`
  - `date32`
* - `TIME`
  - `time64`, with microseconds up to a precision of 6, and nanoseconds above
* - `TIMESTAMP`
  - `timestamp` without a time zone, with seconds for a precision of 0,
    milliseconds up to 3, microseconds up to 6, and nanoseconds above
* - `TIMESTAMP WITH TIME ZONE`
  - `timestamp` with the time zone `UTC`, with microseconds up to a precision of
    6, and nanoseconds above
* - `ARRAY`
  - `list`
* - `MAP`
  - `map`
* - `ROW`
  - `struct`. Fields without a name are `field0`, `field1`, and so on by their
    position.
* - `UUID`
  - `arrow.uuid`, stored as `fixed_size_binary(16)`
* - `JSON`
  - `arrow.json`, stored as `utf8`
* - `VARIANT`
  - `arrow.parquet.variant`, stored as a `struct` with the `binary` fields
    `metadata` and `value`
* - `Geometry`
  - `geoarrow.wkb`, stored as `binary`
* - `SphericalGeography`
  - `geoarrow.wkb` with spherical edges and the coordinate reference system
    `OGC:CRS84`, stored as `binary`
* - Type of a `NULL` literal
  - `null`
* - All other types
  - `arrow.opaque`, stored as `utf8` with the text of the value. The `type_name`
    is the Trino type, and the `vendor_name` is `trino`.
:::

Set the [session property](/sql/set-session) `arrow_variant_as_json` to `true`
to get `VARIANT` as `arrow.json` instead.

### Compatible and strict types

Some values of Trino do not fit in the Arrow types that most clients support.
The session property `arrow_strict_types` determines what happens with them. By
default, it is `false`, and the types are compatible with as many clients as
possible. With `true`, no information is lost without an error, except for the
name of a time zone.

:::{list-table} Compatible and strict types
:widths: 30, 35, 35
:header-rows: 1

* - Values
  - Compatible
  - Strict
* - `TIME`, `TIMESTAMP`, and `TIMESTAMP WITH TIME ZONE` with a precision above 9
  - The digits after the nanoseconds are cut off.
  - `arrow.opaque` with the text of the value
* - `TIMESTAMP WITH TIME ZONE` with a precision up to 9
  - `timestamp` with the time zone `UTC`. The time zone of the value is lost.
  - `arrow.timestamp_with_offset`, stored as a `struct` with the `timestamp` in
    UTC and the `int16` field `offset_minutes`. The unit is the same as for
    `TIMESTAMP`. The name of the time zone is lost. The query fails if the
    offset is not in whole minutes.
* - Geometry with a spatial reference ID
  - The ID is lost.
  - The query fails.
:::

Arrow timestamps with nanoseconds are limited to the years 1677 to 2262. With
compatible and strict types, a query fails if it returns an earlier or later
timestamp in this unit. Cast the values to a precision of 6 or lower to avoid
that.
