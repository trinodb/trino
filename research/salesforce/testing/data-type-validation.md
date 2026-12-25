# Data types

Tested on 2026-12-25 with Trino 485-SNAPSHOT, API version 62.0 and a Salesforce trial organization. 

| Salesforce type | Trino type | Fields in the organization |
|---|---|---|
| id, reference | VARCHAR(18) | 4278 |
| string, picklist, combobox, email, phone, url, textarea, encryptedstring | VARCHAR | 5373 |
| boolean | BOOLEAN | 3683 |
| int | INTEGER | 363 |
| long | BIGINT | 30 |
| double, currency, percent | DOUBLE | 769 |
| date | DATE | 90 |
| datetime | TIMESTAMP(3) WITH TIME ZONE | 2864 |
| time | TIME(3) | 22 |
| multipicklist | VARCHAR, separated by `;` | 4 |
| address | VARCHAR, JSON | 25 |
| base64 | Not exposed | 10 |
| anyType, complexvalue, datacategorygroupreference | VARCHAR | 236 |

`location` maps to JSON text. The organization has no such field: **SKIPPED** live, covered by `testTypes`.

## Why numbers are `DOUBLE`

Salesforce keeps numbers as binary doubles. Values were written to temporary accounts, which were deleted afterwards:

| Written | Returned by Salesforce |
|---|---|
| 1.23456 in a field with 2 decimals | 1.23456 |
| 123456789012345678 | 1.2345678901234568E17 |
| 99999999999999.99 | 99999999999999.98 |

`DECIMAL(18, 2)` cannot hold the first value, so the query failed (SF-01). 15 such values were also found again with `=`, `>=`
and `<=` filters. This changes the type of existing columns from `DECIMAL` to `DOUBLE`. Views or `CREATE TABLE AS`
statements that depend on it need `CAST(amount AS DECIMAL(18, 2))`.

## REST compared with Bulk

All columns and records, read in both modes and compared as sorted rows. Bulk reads fall back to REST when an address is selected,
so wide objects without an address give the strongest evidence:

| Object | Records | Values | Result |
|---|---|---|---|
| account | 205 | 10,455 | PASS |
| contact | 230 | 14,720 | PASS |
| opportunity | 155 | 5,735 | PASS |
| user | 7 | 1,148 | PASS |
| profile | 18 | 7,488 | PASS |
| permissionset | 130 | 54,470 | PASS |
| organization | 1 | 56 | PASS |

`Lead`, `Task`, `Campaign`, `Product2` and `PricebookEntry` have no records. `TestSalesforceLive.testBulkMatchesRest` compares columns without an address over the Bulk API.

## Other checks

| Check | Result | Evidence |
|---|---|---|
| Empty text is `NULL` | PASS | `testValues` |
| Line breaks, quotes and commas in Bulk results | PASS | `testBulkLifecycle` |
| A value that does not fit fails the query | PASS | `testValuesThatDoNotFit` |
| Dates 1700 to 4000 in filters, others compared by Trino | PASS | `testPredicates`, live |
| IDs longer than 18 characters | PASS, none | Sweep of all objects |
