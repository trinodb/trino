# Pushdown

Each pair asks the same question twice. The second form adds a condition that only Trino can evaluate. Five runs each after one
warm-up, live. The table scan is taken from `EXPLAIN ANALYZE`, and shows the clauses of the SOQL that is sent.

| Operation | Statement | Scan in the plan | Records read | Bytes read | Median s | Highest s |
|---|---|---|---|---|---|---|
| filter pushed | `SELECT id FROM account WHERE numberofemployees > 5000` | `table = salesforce:Account WHERE NumberOfEmployees > 5000` | 77 | 1386 | 0.29 | 0.479 |
| filter not pushed | `SELECT id FROM account WHERE numberofemployees > 5000 + 0*length(name)` | `table = salesforce:Account` | 205 | 8029 | 0.285 | 0.347 |
| LIMIT pushed | `SELECT id FROM account LIMIT 5` | `table = salesforce:Account LIMIT 5` | 5 | 90 | 0.17 | 0.344 |
| LIMIT not pushed | `SELECT id FROM account WHERE rand()>=0 LIMIT 5` | `table = salesforce:Account` | 205 | 3690 | 0.34 | 0.49 |
| TopN pushed | `SELECT numberofemployees FROM account ORDER BY numberofemployees DESC NULLS LAST LIMIT 5` | `table = salesforce:Account ORDER BY [NumberOfEmployees DESC NULLS LAST] LIMIT 5` | 5 | 25 | 0.165 | 0.194 |
| TopN not pushed | `SELECT numberofemployees FROM account WHERE rand()>=0 ORDER BY numberofemployees DESC NULLS LAST LIMIT 5` | `table = salesforce:Account` | 205 | 785 | 0.312 | 0.341 |
| count(*) pushed | `SELECT count(*) FROM opportunity` | `table = salesforce:Opportunity GROUP BY []` | 1 | 3 | 0.2 | 0.336 |
| count(*) not pushed | `SELECT count(*) FROM opportunity WHERE rand()>=0` | `table = salesforce:Opportunity` | 155 | 0 | 0.294 | 0.322 |
| max, avg pushed | `SELECT max(closedate), avg(probability) FROM opportunity` | `table = salesforce:Opportunity GROUP BY []` | 1 | 28 | 0.158 | 0.24 |
| max, avg not pushed | `SELECT max(closedate), avg(probability) FROM opportunity WHERE rand()>=0` | `table = salesforce:Opportunity` | 155 | 2190 | 0.303 | 0.415 |
| projection of one column | `SELECT id FROM account` | `table = salesforce:Account` | 205 | 3690 | 0.28 | 0.417 |
| projection of all columns | `SELECT * FROM account` | `table = salesforce:Account` | 205 | 115795 | 0.251 | 0.328 |

The objects are small, so each form needs few requests and the times differ by one round trip at most. The records read show the effect on
larger objects. In the [simulation](performance-after-optimization.md), a filter to 500 of 1,000,000 records takes 2 requests instead of 104, and `count(*)` takes 1.

## Rules

| Operation | Sent to Salesforce | Kept in Trino |
|---|---|---|
| Columns | Only the ones needed |  |
| Filter | Comparison, range, `IN`, `IS NULL`, `NOT` on boolean, number, date and timestamp | `OR` over several columns, `LIKE`, `NOT IN` and ranges on text, values that Salesforce rejects |
| Text and ID filter | `=` and `IN`, as a first reduction | The same filter again, since Salesforce ignores case |
| `LIMIT` | When no filter is left for Trino | Otherwise |
| `ORDER BY` with `LIMIT` | Number, date, timestamp | Text, currency, mixed keys with text |
| Aggregation | `count`, `min`, `max`, `sum`, `avg` within the rules of the documentation | Currency, text `min` and `max`, `sum` of `INTEGER` |
| `GROUP BY` | Only when enabled | By default. With the setting, three groupings returned the same rows as without it; a text key stays in Trino |
| Joins | Never | Always. See L-02 |

Reference: [Trino pushdown](https://trino.io/docs/current/optimizer/pushdown.html).
