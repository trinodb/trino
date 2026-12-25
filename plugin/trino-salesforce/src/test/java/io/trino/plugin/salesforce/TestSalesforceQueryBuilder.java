/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.plugin.salesforce;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.plugin.salesforce.SalesforceTableHandle.Sort;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.Type;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.util.Optional;
import java.util.OptionalLong;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.plugin.salesforce.SalesforceQueryBuilder.buildCountQuery;
import static io.trino.plugin.salesforce.SalesforceQueryBuilder.buildQuery;
import static io.trino.plugin.salesforce.SalesforceQueryBuilder.toPredicate;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestSalesforceQueryBuilder
{
    private static final SalesforceColumnHandle NAME = column("Name", VARCHAR, "string");
    private static final SalesforceColumnHandle EMPLOYEES = column("NumberOfEmployees", INTEGER, "int");
    private static final SalesforceColumnHandle ACTIVE = column("Active__c", BOOLEAN, "boolean");

    @Test
    void testSelect()
    {
        SalesforceTableHandle table = new SalesforceTableHandle("Account");
        assertThat(buildQuery(table, ImmutableList.of(NAME, EMPLOYEES))).isEqualTo("SELECT Name, NumberOfEmployees FROM Account");
        // a field is needed even when no column is read
        assertThat(buildQuery(table, ImmutableList.of())).isEqualTo("SELECT Id FROM Account");
        assertThat(buildCountQuery(table)).isEqualTo("SELECT COUNT() FROM Account");
    }

    @Test
    void testAllClauses()
    {
        SalesforceTableHandle table = new SalesforceTableHandle(
                "Account",
                TupleDomain.withColumnDomains(ImmutableMap.<ColumnHandle, Domain>of(
                        NAME, Domain.singleValue(VARCHAR, utf8Slice("Acme")),
                        EMPLOYEES, Domain.create(ValueSet.ofRanges(Range.greaterThan(INTEGER, 10L)), false))),
                ImmutableList.of(new Sort("NumberOfEmployees", false, false), new Sort("CreatedDate", true, true)),
                OptionalLong.of(5),
                Optional.empty());
        assertThat(buildQuery(table, ImmutableList.of(NAME)))
                .isEqualTo("SELECT Name FROM Account WHERE Name = 'Acme' AND NumberOfEmployees > 10 ORDER BY NumberOfEmployees DESC NULLS LAST, CreatedDate ASC NULLS FIRST LIMIT 5");
        assertThat(buildCountQuery(table)).isEqualTo("SELECT COUNT() FROM Account WHERE Name = 'Acme' AND NumberOfEmployees > 10");
        assertThat(table.toString()).isEqualTo("Account WHERE Name = 'Acme' AND NumberOfEmployees > 10 ORDER BY [NumberOfEmployees DESC NULLS LAST, CreatedDate ASC NULLS FIRST] LIMIT 5");
    }

    @Test
    void testAggregation()
    {
        SalesforceColumnHandle count = new SalesforceColumnHandle("trino_agg_0", BIGINT, "aggregate", false, false, false, false, Optional.of("COUNT(Id)"));
        SalesforceColumnHandle sum = new SalesforceColumnHandle("trino_agg_1", BIGINT, "aggregate", false, false, false, false, Optional.of("SUM(NumberOfEmployees)"));
        SalesforceTableHandle global = new SalesforceTableHandle("Account", TupleDomain.all(), ImmutableList.of(), OptionalLong.empty(), Optional.of(ImmutableList.of()));
        assertThat(buildQuery(global, ImmutableList.of(count, sum))).isEqualTo("SELECT COUNT(Id) trino_agg_0, SUM(NumberOfEmployees) trino_agg_1 FROM Account");
        assertThat(buildQuery(global, ImmutableList.of())).isEqualTo("SELECT COUNT(Id) trino_row_count FROM Account");

        SalesforceTableHandle grouped = new SalesforceTableHandle("Account", TupleDomain.all(), ImmutableList.of(), OptionalLong.empty(), Optional.of(ImmutableList.of("Active__c")));
        assertThat(buildQuery(grouped, ImmutableList.of(ACTIVE, count))).isEqualTo("SELECT Active__c, COUNT(Id) trino_agg_0 FROM Account GROUP BY Active__c");
    }

    @Test
    void testPredicates()
    {
        assertThat(predicate(EMPLOYEES, Domain.singleValue(INTEGER, 5L))).contains("NumberOfEmployees = 5");
        // IN is documented for text only
        assertThat(predicate(EMPLOYEES, Domain.multipleValues(INTEGER, ImmutableList.of(1L, 2L)))).contains("(NumberOfEmployees = 1 OR NumberOfEmployees = 2)");
        assertThat(predicate(EMPLOYEES, Domain.create(ValueSet.ofRanges(Range.range(INTEGER, 1L, true, 9L, false)), true)))
                .contains("((NumberOfEmployees >= 1 AND NumberOfEmployees < 9) OR NumberOfEmployees = null)");
        assertThat(predicate(EMPLOYEES, Domain.onlyNull(INTEGER))).contains("NumberOfEmployees = null");
        assertThat(predicate(EMPLOYEES, Domain.notNull(INTEGER))).contains("NumberOfEmployees != null");
        assertThat(predicate(EMPLOYEES, Domain.all(INTEGER))).isEmpty();

        assertThat(predicate(NAME, Domain.multipleValues(VARCHAR, ImmutableList.of(utf8Slice("a"), utf8Slice("b"))))).contains("Name IN ('a', 'b')");
        // Salesforce orders text by locale, so a range of text stays in Trino
        assertThat(predicate(NAME, Domain.create(ValueSet.ofRanges(Range.greaterThan(VARCHAR, utf8Slice("a"))), false))).isEmpty();

        assertThat(predicate(ACTIVE, Domain.singleValue(BOOLEAN, true))).contains("Active__c = true");
        // NOT active__c. Salesforce rejects a range of a checkbox
        assertThat(predicate(ACTIVE, Domain.create(ValueSet.ofRanges(Range.lessThan(BOOLEAN, true), Range.greaterThan(BOOLEAN, true)), false))).contains("Active__c = false");
        assertThat(predicate(ACTIVE, Domain.multipleValues(BOOLEAN, ImmutableList.of(true, false)))).isEmpty();
        // Salesforce reads a comparison of a checkbox with null as a comparison with false
        assertThat(predicate(ACTIVE, Domain.onlyNull(BOOLEAN))).isEmpty();
        assertThat(predicate(ACTIVE, Domain.notNull(BOOLEAN))).isEmpty();

        assertThat(predicate(column("Amount__c", DOUBLE, "currency"), Domain.singleValue(DOUBLE, 12.5))).contains("Amount__c = 12.5");
        // Salesforce rejects a number above the range of an int without a decimal point, and any number from 1e24
        assertThat(predicate(column("Amount__c", DOUBLE, "currency"), Domain.singleValue(DOUBLE, 3e9))).contains("Amount__c = 3000000000.0");
        assertThat(predicate(column("Amount__c", DOUBLE, "currency"), Domain.singleValue(DOUBLE, -1.2345678901234568e17))).contains("Amount__c = -123456789012345680.0");
        assertThat(predicate(column("Amount__c", DOUBLE, "currency"), Domain.singleValue(DOUBLE, 1e24))).isEmpty();
        assertThat(predicate(EMPLOYEES, Domain.singleValue(INTEGER, (long) Integer.MIN_VALUE))).isEmpty();
        assertThat(predicate(column("Size", BIGINT, "long"), Domain.singleValue(BIGINT, 2147483647L))).contains("Size = 2147483647");
        assertThat(predicate(column("Size", BIGINT, "long"), Domain.singleValue(BIGINT, 2147483648L))).isEmpty();
        // Salesforce rejects text that is no record ID
        assertThat(predicate(column("OwnerId", createVarcharType(18), "reference"), Domain.singleValue(createVarcharType(18), utf8Slice("005000000000001AAA")))).contains("OwnerId = '005000000000001AAA'");
        assertThat(predicate(column("OwnerId", createVarcharType(18), "reference"), Domain.singleValue(createVarcharType(18), utf8Slice("abc")))).isEmpty();
        assertThat(predicate(column("Rating__c", DOUBLE, "double"), Domain.singleValue(DOUBLE, 0.1))).contains("Rating__c = 0.1");
        assertThat(predicate(column("Rating__c", DOUBLE, "double"), Domain.singleValue(DOUBLE, Double.NaN))).isEmpty();
        assertThat(predicate(column("Day__c", DATE, "date"), Domain.singleValue(DATE, LocalDate.of(2024, 1, 15).toEpochDay()))).contains("Day__c = 2024-01-15");
        // Salesforce rejects a date before 1700
        assertThat(predicate(column("Day__c", DATE, "date"), Domain.singleValue(DATE, LocalDate.of(1600, 1, 1).toEpochDay()))).isEmpty();
        assertThat(predicate(column("CreatedDate", TIMESTAMP_TZ_MILLIS, "datetime"), Domain.singleValue(TIMESTAMP_TZ_MILLIS, packDateTimeWithZone(1705314600000L, UTC_KEY))))
                .contains("CreatedDate = 2024-01-15T10:30:00Z");
        assertThat(predicate(column("CreatedDate", TIMESTAMP_TZ_MILLIS, "datetime"), Domain.singleValue(TIMESTAMP_TZ_MILLIS, packDateTimeWithZone(1705314600123L, UTC_KEY))))
                .contains("CreatedDate = 2024-01-15T10:30:00.123Z");

        // not filterable
        assertThat(predicate(new SalesforceColumnHandle("Description", VARCHAR, "textarea", false, false, false, false, Optional.empty()), Domain.singleValue(VARCHAR, utf8Slice("a")))).isEmpty();
        assertThat(predicate(column("Tags__c", VARCHAR, "multipicklist"), Domain.singleValue(VARCHAR, utf8Slice("a")))).isEmpty();
    }

    @Test
    void testEscaping()
    {
        assertThat(predicate(NAME, Domain.singleValue(VARCHAR, utf8Slice("O'Brien \\ \"x\"\n' OR Name != '")))).contains("Name = 'O\\'Brien \\\\ \"x\"\\n\\' OR Name != \\''");
        // no escape exists for other control characters
        assertThat(predicate(NAME, Domain.singleValue(VARCHAR, utf8Slice("a\u0000b")))).isEmpty();
    }

    @Test
    void testIdentifierValidation()
    {
        assertThatThrownBy(() -> new SalesforceTableHandle("Account WHERE x"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> column("Name, (SELECT Id FROM Contacts)", VARCHAR, "string"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SalesforceColumnHandle("a", BIGINT, "aggregate", false, false, false, false, Optional.of("COUNT(Id) FROM User")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Sort("Name DESC", true, true))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static Optional<String> predicate(SalesforceColumnHandle column, Domain domain)
    {
        return toPredicate(column, domain);
    }

    private static SalesforceColumnHandle column(String name, Type type, String fieldType)
    {
        return new SalesforceColumnHandle(name, type, fieldType, true, true, true, true, Optional.empty());
    }
}
