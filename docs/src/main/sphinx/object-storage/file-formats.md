# Object storage file formats

Object storage connectors support one or more file formats specified by the
underlying data source.

(orc-format-configuration)=
## ORC format configuration properties

The following properties are used to configure the read and write operations
with ORC files performed by supported object storage connectors:

:::{list-table} ORC format configuration properties
:widths: 30, 50, 20
:header-rows: 1

* - Property Name
  - Description
  - Default
* - `hive.orc.time-zone`
  - Sets the default time zone for legacy ORC files that did not declare a time
    zone.
  - JVM default
* - `hive.orc.bloom-filters.enabled`
  - Enable bloom filters for predicate pushdown.
  - `false`
* - `hive.orc.read-legacy-short-zone-id`
  - Allow reads on ORC files with short zone ID in the stripe footer.
  - `false`
* - `hive.orc.max-merge-distance`
  - Maximum [data size](prop-type-data-size) of the gap between two ranges of a
    file for them to be merged into a single read request. The equivalent
    catalog session property is `orc_max_merge_distance`.
  - `1MB`
* - `hive.orc.max-buffer-size`
  - [Data size](prop-type-data-size) limit of a merged read request. The
    equivalent catalog session property is `orc_max_buffer_size`.
  - `8MB`
* - `hive.orc.tiny-stripe-threshold`
  - Files and stripes smaller than this [data size](prop-type-data-size) are
    read in a single request. The equivalent catalog session property is
    `orc_tiny_stripe_threshold`.
  - `8MB`
* - `hive.orc.stream-buffer-size`
  - [Data size](prop-type-data-size) of the buffer used to read a stream of a
    column. The equivalent catalog session property is `orc_stream_buffer_size`.
  - `8MB`
* - `hive.orc.max-read-block-size`
  - Soft maximum [data size](prop-type-data-size) of the blocks of data produced
    by the reader. The equivalent catalog session property is
    `orc_max_read_block_size`.
  - `16MB`
* - `hive.orc.default-bloom-filter-fpp`
  - False positive probability of the bloom filters written to ORC files. Must be
    between `0` and `1`, exclusive.
  - `0.05`
* - `hive.orc.writer.stripe-min-size`
  - Minimum [data size](prop-type-data-size) of a stripe. The equivalent catalog
    session property is `orc_optimized_writer_min_stripe_size` in the Hive
    connector, and `orc_writer_min_stripe_size` in the Iceberg connector.
  - `32MB`
* - `hive.orc.writer.stripe-max-size`
  - Maximum [data size](prop-type-data-size) of a stripe. The equivalent catalog
    session property is `orc_optimized_writer_max_stripe_size` in the Hive
    connector, and `orc_writer_max_stripe_size` in the Iceberg connector.
  - `64MB`
* - `hive.orc.writer.stripe-max-rows`
  - Maximum number of rows in a stripe. The equivalent catalog session property
    is `orc_optimized_writer_max_stripe_rows` in the Hive connector, and
    `orc_writer_max_stripe_rows` in the Iceberg connector.
  - `10000000`
* - `hive.orc.writer.row-group-max-rows`
  - Maximum number of rows in a row group. The equivalent catalog session
    property is `orc_writer_max_row_group_rows` in the Iceberg connector.
  - `10000`
* - `hive.orc.writer.dictionary-max-memory`
  - Maximum [data size](prop-type-data-size) of the dictionaries of a stripe.
    The equivalent catalog session property is
    `orc_optimized_writer_max_dictionary_memory` in the Hive connector, and
    `orc_writer_max_dictionary_memory` in the Iceberg connector.
  - `16MB`
* - `hive.orc.writer.string-statistics-limit`
  - Maximum [data size](prop-type-data-size) of string values stored in column
    statistics. The equivalent catalog session property is
    `orc_string_statistics_limit`.
  - `64B`
* - `hive.orc.writer.max-compression-buffer-size`
  - Maximum [data size](prop-type-data-size) of a compression buffer.
  - `256kB`
* - `hive.orc.writer.writer-identification`
  - Writer identification stored in ORC files. Possible values are `TRINO` and
    `LEGACY_HIVE_COMPATIBLE`. Use `LEGACY_HIVE_COMPATIBLE` to write files
    readable by Hive 2.0.0 to 2.2.0.
  - `TRINO`
* - `hive.orc.writer.validation-percentage`
  - Percentage of ORC files to validate after writing them by re-reading the
    whole file. The equivalent catalog session property is
    `orc_optimized_writer_validate_percentage` in the Hive connector, and
    `orc_writer_validate_percentage` in the Iceberg connector.
  - `0`
* - `hive.orc.writer.validation-mode`
  - Level of detail of the validation of written files. Possible values are
    `HASHED`, `DETAILED` and `BOTH`. The equivalent catalog session property is
    `orc_optimized_writer_validate_mode` in the Hive connector, and
    `orc_writer_validate_mode` in the Iceberg connector.
  - `BOTH`
:::

[](file-compression) is automatically performed and some details can be
configured.

## ORC support limitations

[Trino ignores Calendar entry in ORC file metadata.](https://github.com/trinodb/trino/issues/26865)
As a result Trino always treats dates and timestamps as values written using
proleptic Gregorian calendar. This causes incorrect values read when reading
date/time values before Oct 15, 1582 that were written using hybrid
Julian-Gregorian calendar.

(parquet-format-configuration)=
## Parquet format configuration properties

The following properties are used to configure the read and write operations
with Parquet files performed by supported object storage connectors:

:::{list-table} Parquet format configuration properties
:widths: 30, 50, 20
:header-rows: 1

* - Property Name
  - Description
  - Default
* - `parquet.time-zone`
  - Adjusts timestamp values to a specific time zone. For Hive 3.1+, set this to
    UTC.
  - JVM default
* - `parquet.writer.validation-percentage`
  - Percentage of parquet files to validate after write by re-reading the whole
    file. The equivalent catalog session property is
    `parquet_optimized_writer_validation_percentage`. Validation can be turned
    off by setting this property to `0`.
  - `5`
* - `parquet.writer.page-index-enabled`
  - Write column and offset indexes in new Parquet files so readers can skip
    pages for selective filters. The equivalent catalog session property is
    `parquet_writer_page_index_enabled`.
  - `true`
* - `parquet.writer.page-size`
  - Maximum size of pages written by Parquet writer. The equivalent catalog 
    session property is `parquet_writer_page_size`.
  - `1 MB`
* - `parquet.writer.dictionary-page-size`
  - Maximum uncompressed size of a column's dictionary in a row group before
    the Parquet writer falls back to non-dictionary encoding. The equivalent
    catalog session property is `parquet_writer_dictionary_page_size`.
  - `1 MB`
* - `parquet.writer.page-value-count`
  - Maximum values count of pages written by Parquet writer. The equivalent 
    catalog session property is `parquet_writer_page_value_count`.
  - `60000`
* - `parquet.writer.row-group-size`
  - Maximum size of row groups written by Parquet writer. The equivalent 
    catalog session property is `parquet_writer_row_group_size`.
  - `128 MB`
* - `parquet.writer.row-group-max-row-count`
  - Maximum number of rows in row groups written by Parquet writer. The
    equivalent catalog session property is `parquet_writer_row_group_max_row_count`.
  - `unlimited`
* - `parquet.writer.batch-size`
  - Maximum number of rows processed by the parquet writer in a batch.
    The equivalent catalog session property is `parquet_writer_batch_size`.
  - `10000`
* - `parquet.writer.delta-length-byte-array-encoding-enabled`
  - Use `DELTA_LENGTH_BYTE_ARRAY` encoding for `BYTE_ARRAY` columns when
    the Parquet dictionary encoding is not effective.
  - `true`
* - `parquet.use-bloom-filter`
  - Whether bloom filters are used for predicate pushdown when reading Parquet
    files. Set this property to `false` to disable the usage of bloom filters by
    default. The equivalent catalog session property is
    `parquet_use_bloom_filter`.
  - `true`
* - `parquet.use-column-index`
  - Skip reading Parquet pages by using Parquet column indices. The equivalent
    catalog session property is `parquet_use_column_index`.
  - `true`
* - `parquet.ignore-statistics`
  - Ignore statistics from Parquet to allow querying files with corrupted or
    incorrect statistics. The equivalent catalog session property is
    `parquet_ignore_statistics`.
  - `false`
* - `parquet.max-read-block-row-count`
  - Sets the maximum number of rows read in a batch. The equivalent catalog
    session property is named `parquet_max_read_block_row_count` and supported
    by the Delta Lake, Hive, Iceberg and Hudi connectors.
  - `8192`
* - `parquet.small-file-threshold`
  - [Data size](prop-type-data-size) below which a Parquet file is read
    entirely. The equivalent catalog session property is named
    `parquet_small_file_threshold`.
  - `3MB`
* - `parquet.selected-positions-pushdown-enabled`
  - Allow the Parquet reader to use rows selected by query filters to skip
    decoding rejected values and decompressing entirely unselected data pages
    when beneficial. Set to `false` to disable filter selection pushdown.
  - `true`
* - `parquet.experimental.vectorized-decoding.enabled`
  - Enable using Java Vector API (SIMD) for faster decoding of parquet files.
    The equivalent catalog session property is
    `parquet_vectorized_decoding_enabled`.
  - `true`
* - `parquet.max-footer-read-size`
  - Sets the maximum allowed read size for Parquet file footers. Attempting to
    read a file with a footer larger than this value will result in an error.
    This prevents workers from going into full GC or crashing due to poorly
    configured Parquet writers.
  - `15MB`
* - `parquet.footer-read-size`
  - Sets the expected Parquet footer size used for the initial file-tail read.
    If the actual footer is larger, Trino reads the footer again using the
    actual size.
  - `48kB`
* - `parquet.max-page-read-size`
  - Maximum allowed size of a parquet page during reads. Files with parquet pages
    larger than this will generate an exception on read.
  - `500MB`
* - `parquet.max-read-block-size`
  - Soft maximum [data size](prop-type-data-size) of the blocks of data produced by
    the reader. The equivalent catalog session property is
    `parquet_max_read_block_size`.
  - `16MB`
* - `parquet.max-merge-distance`
  - Maximum [data size](prop-type-data-size) of the gap between two ranges of a file
    for them to be merged into a single read request.
  - `1MB`
:::

[](file-compression) is automatically performed and some details can be
configured.
