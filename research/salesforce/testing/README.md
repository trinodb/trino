# Audit of the Salesforce connector

Tested on 2026-12-25 with Trino 485-SNAPSHOT, API version 62.0 and a Salesforce trial organization. Start with [production readiness](production-readiness.md).

| Report | Content |
|---|---|
| [official-api-capability-matrix](official-api-capability-matrix.md) | What Salesforce offers and what is used |
| [plugin-code-review](plugin-code-review.md) | The 13 defects, with cause, fix and evidence |
| [object-discovery-report](object-discovery-report.md) | All objects of the organization |
| [data-type-validation](data-type-validation.md) | Types, and REST compared with Bulk |
| [sql-compatibility-matrix](sql-compatibility-matrix.md) | 72 statements compared with an independent copy |
| [pushdown-analysis](pushdown-analysis.md) | What Salesforce evaluates |
| [rest-api-test-report](rest-api-test-report.md) | Authentication and REST |
| [bulk-api-test-report](bulk-api-test-report.md) | Bulk API jobs |
| [performance-baseline](performance-baseline.md) | Measurements before the fixes |
| [performance-after-optimization](performance-after-optimization.md) | Measurements after, and rejected ideas |
| [concurrency-test-report](concurrency-test-report.md) | 1 to 50 queries at once |
| [security-audit](security-audit.md) | Secrets, injection, access |
| [integration-test-report](integration-test-report.md) | Other catalogs, lifecycle, SQL workbench |
| [production-readiness](production-readiness.md) | Verdict and open steps |
| [known-limitations](known-limitations.md) | What does not work, and why |
| [test-results.json](test-results.json) | All results for programs |

Results are PASS, FAIL, SKIPPED (not run, with the reason), BLOCKED (cannot be run here) or NOT SUPPORTED.

"Live" is the trial organization, with about 600 mock records. "Simulated" is a local server that answers like Salesforce.
No live record was changed, except for temporary accounts that the audit created and deleted.

## Run the tests again

```sh
./mvnw -pl plugin/trino-salesforce verify
# also against a live organization, read-only
SALESFORCE_INSTANCE_URL=... SALESFORCE_CLIENT_ID=... SALESFORCE_CLIENT_SECRET=... \
  ./mvnw -pl plugin/trino-salesforce test -Dtest=TestSalesforceLive
```
