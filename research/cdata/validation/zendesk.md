# Validation of catalog `zendesk`

Run on 2026-12-23 by `docker/cdata/bin/validate.sh`. Read-only.

```
Loaded CData JDBC driver cdata.jdbc.zendesk.ZendeskDriver version 26.0 (26.0.9839.0) from cdata.jdbc.zendesk.jar
nodes: 1, Trino 484-1342-g0c5e086-dirty
```

| Check | Result | Time | First line of output |
| --- | --- | --- | --- |
| Catalog is loaded | PASS | 2s | `system` |
| Schemas are listed | PASS | 2s | `1` |
| Tables are listed | PASS | 2s | `113` |
| Every column has a Trino type | PASS | 4s | `1610` |
| Types in use | PASS | 2s | `bigint, boolean, date, integer, timestamp, varchar` |
| Table used | | | `zendesk.tickets` |
| LIMIT bounds the rows | PASS | 7s | `5` |
| LIMIT is pushed down | PASS | 1s | `limit=5` |
| Full scan with pagination | PASS | 6s | `1016` |
| Aggregation agrees with the scan | PASS | 8s | `1016` |
| Join of two scans | PASS | 8s | `25` |
| Equality filter returns matching rows | PASS | 2s | `1` |
| Equality filter is pushed down | INFO | | `yes` |

Failed checks: 0
