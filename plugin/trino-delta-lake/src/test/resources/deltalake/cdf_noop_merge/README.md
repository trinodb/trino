Data generated using Spark 4.2.1 and Delta Lake 4.4.1:

```sql
CREATE TABLE cdf_noop_merge (id INT, balance INT)
USING delta
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true', 'delta.enableDeletionVectors' = 'false');

INSERT INTO cdf_noop_merge SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 10), (2, 20);

-- Version 2: changes no row, but rewrites the data file without writing any change data
MERGE INTO cdf_noop_merge t
USING (SELECT * FROM VALUES (1, 10), (2, 20) AS v(id, balance)) s
ON t.id = s.id
WHEN MATCHED AND t.balance <> s.balance THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE;

-- Version 3: updates one row
MERGE INTO cdf_noop_merge t
USING (SELECT * FROM VALUES (1, 10), (2, 21) AS v(id, balance)) s
ON t.id = s.id
WHEN MATCHED AND t.balance <> s.balance THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE;
```
