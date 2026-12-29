Data generated using Trino 485-SNAPSHOT, before the checkpoint writer kept the
precision of `timestamp(6)` partition values. Trino 484 writes the same
`partitionValues_parsed` field. The `checkpoint_interval` property makes
version 2 write a checkpoint. Its `partitionValues_parsed.part` field is
declared as `INT64 (TIMESTAMP(MILLIS,false))` and holds both partition values
truncated to `2024-01-01 00:00:00.123`.

```sql
CREATE TABLE timestamp_ntz_partitioned (id INTEGER, part TIMESTAMP(6))
WITH (partitioned_by = ARRAY['part'], checkpoint_interval = 2);

INSERT INTO timestamp_ntz_partitioned VALUES (1, TIMESTAMP '2024-01-01 00:00:00.123456');
INSERT INTO timestamp_ntz_partitioned VALUES (2, TIMESTAMP '2024-01-01 00:00:00.123999');
```
