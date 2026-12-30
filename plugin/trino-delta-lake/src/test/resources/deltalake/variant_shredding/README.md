Data generated using Spark 4.1.0 and OSS Delta Lake 4.4.0, with UTC as the time zone:

```sql
SET spark.sql.shuffle.partitions=1;
-- Use the final name of the table feature instead of variantShredding-preview
SET spark.databricks.delta.variantShredding.forceUsePreviewTableFeature=false;
-- Collect the bounds of the shredded paths
SET spark.databricks.delta.variantShredding.parseFooterForStats=true;
SET spark.databricks.delta.stats.limitPerVariant=100;

CREATE TABLE variant_shredding
(id INT, `V` VARIANT, r STRUCT<n: INT, rv: VARIANT>)
USING delta
LOCATION ?
TBLPROPERTIES (
    'delta.checkpointInterval' = '4',
    'delta.checkpoint.writeStatsAsStruct' = 'true',
    'delta.checkpoint.writeStatsAsJson' = 'true',
    'delta.columnMapping.mode' = 'name',
    'delta.enableDeletionVectors' = 'true');

-- This file is not shredded
INSERT INTO variant_shredding
SELECT /*+ COALESCE(1) */ id, parse_json(j), named_struct('n', id, 'rv', parse_json(j))
FROM VALUES (1, '{"a":1,"B":"before","n":{"x":1.5}}'), (2, null), (3, 'null') t(id, j);

ALTER TABLE variant_shredding SET TBLPROPERTIES ('delta.enableVariantShredding' = 'true');

-- The files of the following inserts are shredded.
-- Spark infers no typed column for a field with values of different types, so set the schema for this insert.
-- The "mixed" value of id 12 does not match its BIGINT column and is stored in the untyped "value" column.
SET spark.sql.variant.forceShreddingSchemaForTest=a BIGINT, B STRING, n STRUCT<x: DECIMAL(18, 1)>, ts TIMESTAMP, d DATE, tn TIMESTAMP_NTZ, dbl DOUBLE, bool BOOLEAN, bin BINARY, mixed BIGINT;
INSERT INTO variant_shredding
SELECT /*+ COALESCE(1) */ id, v, named_struct('n', id, 'rv', v)
FROM (
    SELECT id, to_variant_object(named_struct(
        'a', id,
        'B', concat('name', id),
        'n', named_struct('x', id + 0.5BD),
        'ts', timestamp'2026-01-01 00:00:00' + make_dt_interval(id),
        'd', date'2026-01-01' + id,
        'tn', timestamp_ntz'2026-01-01 00:00:00',
        'dbl', double(id),
        'bool', id = 10,
        'bin', X'01',
        'mixed', if(id = 12, CAST('text' AS VARIANT), CAST(id AS VARIANT)))) v
    FROM VALUES (10), (11), (12) t(id));
RESET spark.sql.variant.forceShreddingSchemaForTest;

DELETE FROM variant_shredding WHERE id = 11;

INSERT INTO variant_shredding
SELECT /*+ COALESCE(1) */ id, parse_json(j), named_struct('n', id, 'rv', parse_json(j))
FROM VALUES (20, '{"a":20,"B":"twenty"}'), (21, '{"a":21,"B":"twenty one"}') t(id, j);
```
