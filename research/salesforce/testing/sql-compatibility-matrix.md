# SQL compatibility

Each statement ran against the live organization and against an independent copy of the same records in SQLite. The copy
was read directly from Salesforce, not through Trino. **72 of 72 statements returned the same rows.**
The first run gave 65 of 66 and found SF-07; six statements were added after the fix.

"Records read" is what Trino received from Salesforce. The live objects are small: 205 accounts, 230 contacts, 155 opportunities.

| Feature | Statement | Rows | Records read | Evaluated by | Result |
|---|---|---|---|---|---|
| SELECT, projection | `SELECT id, name FROM account` | 205 | 205 | Pushed down | PASS |
| SELECT DISTINCT | `SELECT DISTINCT industry FROM account` | 12 | 205 | Trino | PASS |
| = number | `SELECT id FROM account WHERE numberofemployees = 120` | 0 | 0 | Pushed down | PASS |
| <> number | `SELECT id FROM account WHERE numberofemployees <> 120` | 205 | 205 | Pushed down | PASS |
| > large number | `SELECT id FROM account WHERE annualrevenue > 3000000000` | 20 | 20 | Pushed down | PASS |
| < and >= | `SELECT id FROM account WHERE numberofemployees >= 50 AND numberofemployees < 500` | 47 | 47 | Pushed down | PASS |
| BETWEEN | `SELECT id FROM opportunity WHERE amount BETWEEN 10000 AND 90000.5` | 72 | 72 | Pushed down | PASS |
| IN text | `SELECT id FROM account WHERE industry IN ('Energy','Banking')` | 29 | 29 | Partly pushed down | PASS |
| IN number | `SELECT id FROM opportunity WHERE probability IN (10, 50, 100)` | 86 | 86 | Pushed down | PASS |
| NOT IN | `SELECT id FROM account WHERE industry NOT IN ('Energy','Banking')` | 176 | 205 | Trino | PASS |
| = text, exact case | `SELECT id FROM account WHERE industry = 'energy'` | 0 | 23 | Partly pushed down | PASS |
| = invalid ID | `SELECT id FROM account WHERE id = 'abc'` | 0 | 205 | Trino | PASS |
| = date | `SELECT id FROM opportunity WHERE closedate = (SELECT min(closedate) FROM opportunity)` | 1 | 156 | Partly pushed down | PASS |
| date range | `SELECT id FROM opportunity WHERE closedate >= DATE '2026-06-01' AND closedate < DATE '2027-01-01'` | 33 | 33 | Pushed down | PASS |
| LIKE prefix | `SELECT id FROM account WHERE name LIKE 'H%'` | 14 | 205 | Trino | PASS |
| NOT LIKE | `SELECT id FROM account WHERE name NOT LIKE '%a%'` | 55 | 205 | Trino | PASS |
| AND, OR, NOT over columns | `SELECT id FROM account WHERE (industry = 'Energy' OR numberofemployees > 1000) AND NOT (billingcountry = 'Germany')` | 36 | 205 | Trino | PASS |
| OR on one column | `SELECT id FROM account WHERE numberofemployees < 20 OR numberofemployees > 5000` | 81 | 81 | Pushed down | PASS |
| IS NULL | `SELECT id FROM account WHERE annualrevenue IS NULL` | 0 | 0 | Pushed down | PASS |
| IS NOT NULL | `SELECT id FROM account WHERE website IS NOT NULL` | 201 | 201 | Partly pushed down | PASS |
| IS NULL text | `SELECT id FROM account WHERE industry IS NULL` | 0 | 0 | Partly pushed down | PASS |
| boolean | `SELECT id FROM opportunity WHERE iswon` | 50 | 50 | Pushed down | PASS |
| NOT boolean | `SELECT id FROM opportunity WHERE NOT isclosed` | 75 | 75 | Pushed down | PASS |
| ORDER BY number LIMIT | `SELECT id, numberofemployees FROM account ORDER BY numberofemployees DESC NULLS LAST, id LIMIT 7` | 7 | 205 | Trino | PASS |
| ORDER BY currency LIMIT | `SELECT id, amount FROM opportunity ORDER BY amount DESC NULLS LAST, id LIMIT 7` | 7 | 155 | Trino | PASS |
| ORDER BY text LIMIT | `SELECT name, id FROM account ORDER BY name, id LIMIT 7` | 7 | 205 | Trino | PASS |
| ORDER BY NULLS FIRST | `SELECT id, numberofemployees FROM account ORDER BY numberofemployees NULLS FIRST, id LIMIT 7` | 7 | 205 | Trino | PASS |
| OFFSET | `SELECT id FROM account ORDER BY id OFFSET 10 ROWS LIMIT 5` | 5 | 205 | Trino | PASS |
| LIMIT 0 | `SELECT id FROM account LIMIT 0` | 0 | 0 | Answered by Trino without a request | PASS |
| count(*) | `SELECT count(*) FROM account` | 1 | 1 | Pushed down | PASS |
| count(*) with exact filter | `SELECT count(*) FROM opportunity WHERE probability >= 50` | 1 | 1 | Pushed down | PASS |
| count(*) with text filter | `SELECT count(*) FROM account WHERE industry = 'Energy'` | 1 | 23 | Partly pushed down | PASS |
| count(x) | `SELECT count(website), count(industry) FROM account` | 1 | 1 | Pushed down | PASS |
| sum, avg | `SELECT sum(amount), avg(amount) FROM opportunity` | 1 | 155 | Trino | PASS |
| min, max number | `SELECT min(numberofemployees), max(numberofemployees) FROM account` | 1 | 1 | Pushed down | PASS |
| avg of double | `SELECT avg(probability), sum(probability) FROM opportunity` | 1 | 1 | Pushed down | PASS |
| sum of integer | `SELECT sum(numberofemployees) FROM account` | 1 | 205 | Trino | PASS |
| min, max date | `SELECT min(closedate), max(closedate) FROM opportunity` | 1 | 1 | Pushed down | PASS |
| min, max text | `SELECT min(name), max(name) FROM account` | 1 | 205 | Trino | PASS |
| count DISTINCT text | `SELECT count(DISTINCT industry) FROM account` | 1 | 205 | Trino | PASS |
| count DISTINCT number | `SELECT count(DISTINCT numberofemployees) FROM account` | 1 | 205 | Trino | PASS |
| aggregate over no rows | `SELECT count(*), max(numberofemployees) FROM account WHERE numberofemployees > 2000000000` | 1 | 1 | Pushed down | PASS |
| IS FALSE | `SELECT id FROM opportunity WHERE isclosed IS NOT TRUE` | 75 | 155 | Trino | PASS |
| boolean <> | `SELECT id FROM opportunity WHERE iswon <> true` | 105 | 105 | Pushed down | PASS |
| ORDER BY number LIMIT, pushed | `SELECT numberofemployees FROM account ORDER BY numberofemployees DESC NULLS LAST LIMIT 9` | 9 | 9 | Partly pushed down | PASS |
| ORDER BY date LIMIT, pushed | `SELECT closedate FROM opportunity ORDER BY closedate LIMIT 9` | 9 | 9 | Partly pushed down | PASS |
| filter with ORDER BY currency LIMIT | `SELECT amount FROM opportunity WHERE iswon ORDER BY amount DESC NULLS LAST LIMIT 5` | 5 | 50 | Partly pushed down | PASS |
| invalid ID in join | `SELECT a.id FROM account a JOIN opportunity o ON a.id = o.name` | 0 | 360 | Trino | PASS |
| GROUP BY text | `SELECT industry, count(*), sum(annualrevenue) FROM account GROUP BY industry` | 12 | 205 | Trino | PASS |
| GROUP BY boolean | `SELECT iswon, count(*) FROM opportunity GROUP BY iswon` | 2 | 155 | Trino | PASS |
| GROUP BY HAVING | `SELECT stagename, count(*) FROM opportunity GROUP BY stagename HAVING count(*) > 10` | 6 | 155 | Trino | PASS |
| GROUPING SETS | `SELECT industry, billingcountry, count(*) FROM account GROUP BY GROUPING SETS ((industry),(billingcountry))` | 18 | 205 | Trino | PASS |
| INNER JOIN | `SELECT a.name, o.name, o.amount FROM account a JOIN opportunity o ON o.accountid = a.id WHERE o.amount > 50000` | 115 | 320 | Partly pushed down | PASS |
| LEFT JOIN | `SELECT a.id, o.id FROM account a LEFT JOIN opportunity o ON o.accountid = a.id` | 272 | 360 | Trino | PASS |
| RIGHT JOIN | `SELECT a.id, c.id FROM contact c RIGHT JOIN account a ON c.accountid = a.id` | 335 | 435 | Trino | PASS |
| FULL OUTER JOIN | `SELECT a.id, o.id FROM account a FULL JOIN opportunity o ON o.accountid = a.id AND o.iswon` | 316 | 360 | Trino | PASS |
| three table join | `SELECT a.billingcountry, count(DISTINCT c.id), count(DISTINCT o.id) FROM account a JOIN contact c ON c.accountid = a.id JOIN opportunity o ON o.accountid = a.id GROUP BY a.billingcountry` | 5 | 590 | Trino | PASS |
| IN subquery | `SELECT id FROM account WHERE id IN (SELECT accountid FROM opportunity WHERE iswon)` | 44 | 255 | Partly pushed down | PASS |
| NOT EXISTS | `SELECT id FROM account a WHERE NOT EXISTS (SELECT 1 FROM contact c WHERE c.accountid = a.id)` | 105 | 435 | Trino | PASS |
| scalar subquery | `SELECT id FROM opportunity WHERE amount > (SELECT avg(amount) FROM opportunity)` | 54 | 311 | Trino | PASS |
| CTE | `WITH w AS (SELECT accountid, sum(amount) t FROM opportunity WHERE iswon GROUP BY accountid) SELECT a.name, w.t FROM w JOIN account a ON a.id = w.accountid` | 44 | 255 | Partly pushed down | PASS |
| UNION | `SELECT accountid FROM contact UNION SELECT accountid FROM opportunity` | 100 | 385 | Trino | PASS |
| UNION ALL | `SELECT name FROM account UNION ALL SELECT name FROM opportunity` | 360 | 360 | Trino | PASS |
| EXCEPT | `SELECT id FROM account EXCEPT SELECT accountid FROM opportunity` | 117 | 360 | Trino | PASS |
| INTERSECT | `SELECT accountid FROM contact INTERSECT SELECT accountid FROM opportunity` | 88 | 385 | Trino | PASS |
| window functions | `SELECT id, rank() OVER (PARTITION BY stagename ORDER BY amount DESC, id), sum(amount) OVER (PARTITION BY accountid) FROM opportunity` | 155 | 155 | Trino | PASS |
| CASE WHEN | `SELECT id, CASE WHEN amount >= 100000 THEN 'large' WHEN amount IS NULL THEN 'none' ELSE 'small' END FROM opportunity` | 155 | 155 | Trino | PASS |
| CAST | `SELECT id, CAST(probability AS integer) FROM opportunity` | 155 | 155 | Trino | PASS |
| TRY_CAST | `SELECT id, TRY_CAST(name AS integer) FROM account` | 205 | 205 | Trino | PASS |
| string functions | `SELECT id, upper(name), length(name), substr(name, 2, 3), name \|\| '!' FROM account` | 205 | 205 | Trino | PASS |
| date functions | `SELECT id, year(closedate), month(closedate) FROM opportunity` | 155 | 155 | Trino | PASS |
| math functions | `SELECT id, abs(amount), mod(CAST(probability AS integer), 7), round(amount) FROM opportunity` | 155 | 155 | Trino | PASS |

## Not supported

`INSERT`, `UPDATE`, `DELETE`, `MERGE`, `CREATE TABLE` and `DROP TABLE` were tried and are refused with `NOT_SUPPORTED`. The connector is read-only.
