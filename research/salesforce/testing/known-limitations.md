# Known limitations

| ID | Limitation | Detail |
|---|---|---|
| L-01 | One split per scan | Salesforce offers no stable way to divide a query result. A scan does not get faster with more workers |
| L-02 | No dynamic filtering | A selective join reads the whole probe side. This is a missing feature, not a defect |
| L-03 | 31 system objects need a filter or a `LIMIT` that Salesforce requires | `FieldDefinition`, `EntityParticle`, `ContentDocumentLink` and others. The same query fails when sent directly |
| L-04 | Two big objects cannot be counted | `ActivityFieldHistory` and `RecordActionHistory`: Salesforce answers `COUNT` with HTTP 500 |
| L-05 | `DataType` returns one page only | Reading more than 2,000 of its 4,824 records fails with `EXCEEDED_ID_LIMIT`. `LIMIT 2000` works |
| L-06 | `base64` fields are not exposed | A query returns a URL, not the content |
| L-07 | Relationship queries, SOSL, `queryAll` (deleted records) and writes are not supported | Use joins in Trino |
| L-08 | A page of records is held in memory and not reported to Trino | 2,000 records in REST, 10,000 in Bulk. Lower `salesforce.bulk.results-page-size` for records with long text |
| L-09 | `GROUP BY` is off by default | Salesforce fails a grouped query with more than 2,000 groups |
| L-10 | `currency` is not sorted or aggregated by Salesforce | Amounts are converted in an organization with several currencies |
| L-11 | `DOUBLE` holds about 15 to 17 digits | Salesforce has the same limit. `CAST(amount AS DECIMAL(18, 2))` gives fixed decimals |
| L-12 | All users of a catalog share one Salesforce user | Restrict access in Trino |
