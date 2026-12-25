# Object discovery

Tested on 2026-12-25 with Trino 485-SNAPSHOT, API version 62.0 and a Salesforce trial organization. 

| Check | Result |
|---|---|
| Objects reported by Salesforce | 1,237 |
| Queryable for the integration user | 1,039 |
| Listed by Trino in `default` | 1,039, the same set |
| Not queryable, not listed | 198 |
| Fields described | 17,747 |

## Queryable objects by class

| Class | Objects |
|---|---|
| Standard and system | 720 |
| History (`History`) | 118 |
| Sharing (`Share`) | 117 |
| Data Cloud (`__dlm`) | 79 |
| Other `__` suffix | 5 |

Classes come from the name suffix. Classes the organization does not have could not be tested:

| Class | Status |
|---|---|
| Custom objects (`__c`), managed package objects | **BLOCKED**: this trial organization cannot create custom objects. Naming and access are covered by unit tests |
| External objects (`__x`), custom big objects (`__b`) | **BLOCKED**: none in the organization |
| Platform events, change events | **NOT SUPPORTED**: Salesforce marks them as not queryable |
| Standard big objects | PASS for reading; counting two of them fails, see L-04 |

## Reading every object

`SELECT * ... LIMIT 5` was run for each object and compared value by value with the same SOQL sent directly.

|  | Before the fixes | After the fixes |
|---|---|---|
| Objects read | 1,039 (all) | 183: every object with records, and all that had failed because of the connector |
| Failures caused by the connector | 8 | 0 |
| Failures that Salesforce also returns directly | 31 | not repeated |
| Values compared | 12,382 | 17,220 |
| Different column lists or row counts | 0 | 0 |

After the fixes, three objects differ from the direct query, each because the data changes between two reads:
`OauthToken` (a token that is generated for each query), `UserLicense` (a time of last update one second apart) and `Publisher` (rows with
the same `Id` in no fixed order). Of the other 856 objects, 825 had no records and were read without an error before the fixes, and 31 need a filter. They were not read again.

## Objects that need a filter

These 31 fail without a filter that Salesforce requires. The error message names it:

`ActionableListMember`, `AppTabMember`, `ColorDefinition`, `ContentDocumentLink`, `ContentFolderItem`, `ContentFolderMember`, `DataStatistics`, `EntityParticle`, `FieldDefinition`, `FlowTestView`, `FlowVariableView`, `FlowVersionView`, `IconDefinition`, `ListViewChartInstance`, `NetworkUserHistoryRecent`, `OutgoingEmail`, `OutgoingEmailRelation`, `OwnerChangeOptionInfo`, `PicklistValueInfo`, `PlatformAction`, `RelatedListColumnDefinition`, `RelatedListDefinition`, `RelationshipDomain`, `RelationshipInfo`, `SearchLayout`, `SiteDetail`, `UserEmailCalendarSync`, `UserEntityAccess`, `UserFieldAccess`, `UserRecordAccess`, `Vote`
