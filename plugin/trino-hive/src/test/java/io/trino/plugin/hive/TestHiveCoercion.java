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
package io.trino.plugin.hive;

import io.trino.Session;
import io.trino.metastore.Column;
import io.trino.metastore.HiveMetastore;
import io.trino.metastore.HiveMetastoreFactory;
import io.trino.metastore.HiveType;
import io.trino.metastore.Table;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.MaterializedResult;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.metastore.PrincipalPrivileges.NO_PRIVILEGES;
import static io.trino.plugin.hive.HiveStorageFormat.ORC;
import static io.trino.plugin.hive.HiveStorageFormat.PARQUET;
import static io.trino.plugin.hive.TestingHiveUtils.getConnectorService;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static java.lang.String.format;
import static java.util.Locale.ENGLISH;
import static org.assertj.core.api.Assertions.assertThat;

public class TestHiveCoercion
        extends AbstractTestQueryFramework
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return HiveQueryRunner.builder()
                .addHiveProperty("hive.metastore-cache-ttl", "0s")
                .build();
    }

    @ParameterizedTest
    @EnumSource(value = HiveStorageFormat.class, names = {"ORC", "PARQUET", "TEXTFILE", "RCTEXT", "RCBINARY", "SEQUENCEFILE"})
    public void testPartitionedHiveCoercions(HiveStorageFormat format)
    {
        String tableName = format("coercion_%s_%s", format.name().toLowerCase(ENGLISH), randomNameSuffix());
        Session nanosSession = Session.builder(getSession())
                .setCatalogSessionProperty("hive", "timestamp_precision", "NANOSECONDS")
                .build();

        assertUpdate(
                nanosSession,
                """
                CREATE TABLE %s (
                    row_to_row ROW(keep varchar, ti2si tinyint, si2int smallint, int2bi int, bi2vc bigint, lower2uppercase bigint),
                    list_to_list ARRAY(ROW(ti2int tinyint, si2bi smallint, bi2vc bigint, remove varchar)),
                    map_to_map MAP(tinyint, ROW(ti2bi tinyint, int2bi int, float2double real)),
                    boolean_to_varchar boolean,
                    string_to_boolean varchar,
                    tinyint_to_smallint tinyint,
                    smallint_to_int smallint,
                    int_to_bigint int,
                    bigint_to_double bigint,
                    bigint_to_varchar bigint,
                    bigint_to_shortdecimal bigint,
                    float_to_double real,
                    float_infinity_to_string real,
                    double_to_float double,
                    double_infinity_to_string double,
                    shortdecimal_to_longdecimal decimal(10,2),
                    longdecimal_to_shortdecimal decimal(20,12),
                    shortdecimal_to_smallint decimal(10,2),
                    too_big_shortdecimal_to_smallint decimal(10,2),
                    decimal_to_double decimal(10,5),
                    short_decimal_to_varchar decimal(10,5),
                    varchar_to_tinyint varchar(4),
                    varchar_to_integer varchar(11),
                    varchar_to_bigger_varchar varchar(3),
                    varchar_to_smaller_varchar varchar(3),
                    varchar_to_date varchar(10),
                    varchar_to_double varchar(40),
                    date_to_string date,
                    char_to_bigger_char char(3),
                    char_to_smaller_char char(3),
                    char_to_smaller_varchar char(3),
                    string_to_char varchar,
                    timestamp_to_date timestamp(9),
                    timestamp_to_string timestamp(9),
                    timestamp_to_smaller_varchar timestamp(9),
                    binary_to_string varbinary,
                    binary_to_smaller_varchar varbinary,
                    id bigint
                ) WITH (format = '%s', partitioned_by = ARRAY['id'])
                """.formatted(tableName, format.name()));

        try {
            assertUpdate(
                    nanosSession,
                    """
                    INSERT INTO %s VALUES (
                        ROW('as is', TINYINT '-1', SMALLINT '2', 3, BIGINT '4', BIGINT '5'),
                        ARRAY[ROW(TINYINT '1', SMALLINT '2', BIGINT '3', 'drop me')],
                        MAP(ARRAY[TINYINT '1'], ARRAY[ROW(TINYINT '2', 3, REAL '1.5')]),
                        true,
                        'true',
                        TINYINT '2',
                        SMALLINT '3',
                        4,
                        BIGINT '12345',
                        BIGINT '123456',
                        BIGINT '12345',
                        REAL '1.5',
                        REAL 'Infinity',
                        DOUBLE '1.5',
                        DOUBLE '-Infinity',
                        DECIMAL '12345678.12',
                        DECIMAL '12345678.123456123456',
                        DECIMAL '143.99',
                        DECIMAL '312342.99',
                        DECIMAL '12345.12345',
                        DECIMAL '12345.12345',
                        '42',
                        '12345',
                        'abc',
                        'abc',
                        '2023-09-27',
                        '123.5',
                        DATE '2023-09-27',
                        CHAR 'ab ',
                        CHAR 'abc',
                        CHAR 'abc',
                        'abcdef',
                        TIMESTAMP '2023-09-27 12:13:14.123456789',
                        TIMESTAMP '2023-09-27 12:13:14.123456789',
                        TIMESTAMP '2023-09-27 12:13:14.123456789',
                        X'616263',
                        X'616263',
                        BIGINT '1'
                    )
                    """.formatted(tableName),
                    1);

            replaceTableColumns(tableName, Map.ofEntries(
                    Map.entry("row_to_row", HiveType.valueOf("struct<keep:string,ti2si:smallint,si2int:int,int2bi:bigint,bi2vc:string,LOWER2UPPERCASE:bigint>")),
                    Map.entry("list_to_list", HiveType.valueOf("array<struct<ti2int:int,si2bi:bigint,bi2vc:string>>")),
                    Map.entry("map_to_map", HiveType.valueOf("map<int,struct<ti2bi:bigint,int2bi:bigint,float2double:double,add:tinyint>>")),
                    Map.entry("boolean_to_varchar", HiveType.valueOf("varchar(5)")),
                    Map.entry("string_to_boolean", HiveType.HIVE_BOOLEAN),
                    Map.entry("tinyint_to_smallint", HiveType.HIVE_SHORT),
                    Map.entry("smallint_to_int", HiveType.HIVE_INT),
                    Map.entry("int_to_bigint", HiveType.HIVE_LONG),
                    Map.entry("bigint_to_double", HiveType.HIVE_DOUBLE),
                    Map.entry("bigint_to_varchar", HiveType.valueOf("varchar(30)")),
                    Map.entry("bigint_to_shortdecimal", HiveType.valueOf("decimal(10,2)")),
                    Map.entry("float_to_double", HiveType.HIVE_DOUBLE),
                    Map.entry("float_infinity_to_string", HiveType.HIVE_STRING),
                    Map.entry("double_to_float", HiveType.HIVE_FLOAT),
                    Map.entry("double_infinity_to_string", HiveType.HIVE_STRING),
                    Map.entry("shortdecimal_to_longdecimal", HiveType.valueOf("decimal(20,4)")),
                    Map.entry("longdecimal_to_shortdecimal", HiveType.valueOf("decimal(12,2)")),
                    Map.entry("shortdecimal_to_smallint", HiveType.HIVE_SHORT),
                    Map.entry("too_big_shortdecimal_to_smallint", HiveType.HIVE_SHORT),
                    Map.entry("decimal_to_double", HiveType.HIVE_DOUBLE),
                    Map.entry("short_decimal_to_varchar", HiveType.HIVE_STRING),
                    Map.entry("varchar_to_tinyint", HiveType.HIVE_BYTE),
                    Map.entry("varchar_to_integer", HiveType.HIVE_INT),
                    Map.entry("varchar_to_bigger_varchar", HiveType.valueOf("varchar(4)")),
                    Map.entry("varchar_to_smaller_varchar", HiveType.valueOf("varchar(2)")),
                    Map.entry("varchar_to_date", HiveType.HIVE_DATE),
                    Map.entry("varchar_to_double", HiveType.HIVE_DOUBLE),
                    Map.entry("date_to_string", HiveType.HIVE_STRING),
                    Map.entry("char_to_bigger_char", HiveType.valueOf("char(4)")),
                    Map.entry("char_to_smaller_char", HiveType.valueOf("char(2)")),
                    Map.entry("char_to_smaller_varchar", HiveType.valueOf("varchar(2)")),
                    Map.entry("string_to_char", HiveType.valueOf("char(2)")),
                    Map.entry("timestamp_to_date", HiveType.HIVE_DATE),
                    Map.entry("timestamp_to_string", HiveType.HIVE_STRING),
                    Map.entry("timestamp_to_smaller_varchar", HiveType.valueOf("varchar(4)")),
                    Map.entry("binary_to_string", HiveType.HIVE_STRING),
                    Map.entry("binary_to_smaller_varchar", HiveType.valueOf("varchar(2)"))));

            // Verify nested coercions (field widening, field removal, field addition, case change)
            assertThat(query(
                    nanosSession,
                    "SELECT row_to_row.keep, row_to_row.ti2si, row_to_row.si2int, row_to_row.int2bi, row_to_row.bi2vc, row_to_row.lower2uppercase FROM " + tableName))
                    .matches("VALUES (VARCHAR 'as is', SMALLINT '-1', 2, BIGINT '3', VARCHAR '4', BIGINT '5')");
            assertThat(query(
                    nanosSession,
                    "SELECT list_to_list[1].ti2int, list_to_list[1].si2bi, list_to_list[1].bi2vc FROM " + tableName))
                    .matches("VALUES (1, BIGINT '2', VARCHAR '3')");
            assertThat(query(
                    nanosSession,
                    "SELECT map_to_map[1].ti2bi, map_to_map[1].int2bi, map_to_map[1].float2double, map_to_map[1].add FROM " + tableName))
                    .matches("VALUES (BIGINT '2', BIGINT '3', DOUBLE '1.5', CAST(NULL AS tinyint))");

            // Verify scalar, overflow, truncation, infinity, date, timestamp, and binary coercions
            MaterializedResult result = computeActual(
                    nanosSession,
                    """
                    SELECT
                        boolean_to_varchar,
                        string_to_boolean,
                        tinyint_to_smallint,
                        smallint_to_int,
                        int_to_bigint,
                        bigint_to_double,
                        bigint_to_varchar,
                        bigint_to_shortdecimal,
                        float_to_double,
                        float_infinity_to_string,
                        double_to_float,
                        double_infinity_to_string,
                        shortdecimal_to_longdecimal,
                        longdecimal_to_shortdecimal,
                        shortdecimal_to_smallint,
                        decimal_to_double,
                        short_decimal_to_varchar,
                        varchar_to_tinyint,
                        varchar_to_integer,
                        varchar_to_bigger_varchar,
                        varchar_to_smaller_varchar,
                        varchar_to_date,
                        varchar_to_double,
                        date_to_string,
                        char_to_bigger_char,
                        char_to_smaller_char,
                        char_to_smaller_varchar,
                        string_to_char,
                        timestamp_to_date,
                        timestamp_to_smaller_varchar,
                        binary_to_string,
                        binary_to_smaller_varchar
                    FROM %s
                    """.formatted(tableName));

            List<Object> row = getOnlyElement(result.getMaterializedRows()).getFields();
            assertThat(row.get(0)).isEqualTo("TRUE");
            assertThat(row.get(1)).isEqualTo(format == ORC ? null : true);
            assertThat(row.get(2)).isEqualTo((short) 2);
            assertThat(row.get(3)).isEqualTo(3);
            assertThat(row.get(4)).isEqualTo(4L);
            assertThat(row.get(5)).isEqualTo(12345.0);
            assertThat(row.get(6)).isEqualTo("123456");
            assertThat(row.get(7)).isEqualTo(new BigDecimal("12345.00"));
            assertThat(row.get(8)).isEqualTo(1.5);
            assertThat(row.get(9)).isEqualTo("Infinity");
            assertThat(row.get(10)).isEqualTo(1.5f);
            assertThat(row.get(11)).isEqualTo("-Infinity");
            assertThat(row.get(12)).isEqualTo(new BigDecimal("12345678.1200"));
            assertThat(row.get(13)).isEqualTo(new BigDecimal("12345678.12"));
            assertThat(row.get(14)).isEqualTo((short) 143);
            assertThat(row.get(15)).isEqualTo(12345.12345);
            assertThat(row.get(16)).isEqualTo("12345.12345");
            assertThat(row.get(17)).isEqualTo((byte) 42);
            assertThat(row.get(18)).isEqualTo(12345);
            assertThat(row.get(19)).isEqualTo("abc");
            assertThat(row.get(20)).isEqualTo("ab");
            assertThat(row.get(21)).isEqualTo(LocalDate.of(2023, 9, 27));
            assertThat(row.get(22)).isEqualTo(123.5);
            assertThat(row.get(23)).isEqualTo("2023-09-27");
            assertThat(row.get(24)).isEqualTo("ab  ");
            assertThat(row.get(25)).isEqualTo("ab");
            assertThat(row.get(26)).isEqualTo("ab");
            assertThat(row.get(27)).isEqualTo("ab");
            assertThat(row.get(28)).isEqualTo(LocalDate.of(2023, 9, 27));
            assertThat(row.get(29)).isEqualTo("2023");
            assertThat(row.get(30)).isEqualTo(format == ORC ? "61 62 63" : "abc");
            assertThat(row.get(31)).isEqualTo(format == ORC ? "61" : "ab");

            // Decimal overflow to smallint coerces to NULL; timestamp_to_string preserves exact nanosecond value
            assertThat(computeScalar(nanosSession, "SELECT too_big_shortdecimal_to_smallint FROM " + tableName)).isNull();
            assertThat(computeScalar(nanosSession, "SELECT count(*) FROM " + tableName + " WHERE too_big_shortdecimal_to_smallint IS NULL")).isEqualTo(1L);
            assertThat((String) computeScalar(nanosSession, "SELECT timestamp_to_string FROM " + tableName))
                    .isEqualTo("2023-09-27 12:13:14.123456789");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    @Test
    public void testAvroAndUnpartitionedCoercions()
    {
        // AVRO partitioned int -> bigint & float -> double
        String avroTable = "coercion_avro_" + randomNameSuffix();
        assertUpdate("CREATE TABLE %s (int_to_bigint int, float_to_double real, id bigint) WITH (format = 'AVRO', partitioned_by = ARRAY['id'])".formatted(avroTable));
        try {
            assertUpdate("INSERT INTO %s VALUES (2323, REAL '0.5', 1), (-2323, REAL '-1.5', 1)".formatted(avroTable), 2);
            replaceTableColumns(avroTable, Map.of(
                    "int_to_bigint", HiveType.HIVE_LONG,
                    "float_to_double", HiveType.HIVE_DOUBLE));
            assertThat(query("SELECT int_to_bigint, float_to_double, id FROM " + avroTable))
                    .matches("VALUES (BIGINT '2323', DOUBLE '0.5', BIGINT '1'), (BIGINT '-2323', DOUBLE '-1.5', BIGINT '1')");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + avroTable);
        }

        // Unpartitioned ORC & PARQUET coercion (including timestamp precision)
        for (HiveStorageFormat format : List.of(ORC, PARQUET)) {
            String unpartTable = "coercion_unpart_" + format.name().toLowerCase(ENGLISH) + "_" + randomNameSuffix();
            Session nanosSession = Session.builder(getSession())
                    .setCatalogSessionProperty("hive", "timestamp_precision", "NANOSECONDS")
                    .build();
            assertUpdate(nanosSession, "CREATE TABLE %s (int_col int, ts_col timestamp(9)) WITH (format = '%s')".formatted(unpartTable, format.name()));
            try {
                assertUpdate(nanosSession, "INSERT INTO %s VALUES (42, TIMESTAMP '2023-09-27 12:13:14.123456789')".formatted(unpartTable), 1);
                replaceTableColumns(unpartTable, Map.of(
                        "int_col", HiveType.HIVE_LONG,
                        "ts_col", HiveType.HIVE_STRING));
                assertThat(query(nanosSession, "SELECT int_col FROM " + unpartTable)).matches("VALUES BIGINT '42'");
                for (String precision : List.of("MILLISECONDS", "MICROSECONDS", "NANOSECONDS")) {
                    Session precisionSession = Session.builder(getSession())
                            .setCatalogSessionProperty("hive", "timestamp_precision", precision)
                            .build();
                    // TIMESTAMP -> STRING coercion reads full stored nanosecond precision regardless of session timestamp_precision
                    assertThat((String) computeScalar(precisionSession, "SELECT ts_col FROM " + unpartTable))
                            .isEqualTo("2023-09-27 12:13:14.123456789");
                }
            }
            finally {
                assertUpdate("DROP TABLE IF EXISTS " + unpartTable);
            }
        }
    }

    @ParameterizedTest
    @EnumSource(value = HiveStorageFormat.class, names = {"ORC", "PARQUET", "TEXTFILE", "RCTEXT", "RCBINARY", "SEQUENCEFILE"})
    public void testTimestampPrecisionCoercion(HiveStorageFormat format)
    {
        String tableName = format("coercion_ts_%s_%s", format.name().toLowerCase(ENGLISH), randomNameSuffix());
        Session nanosSession = Session.builder(getSession())
                .setCatalogSessionProperty("hive", "timestamp_precision", "NANOSECONDS")
                .build();
        assertUpdate(
                nanosSession,
                """
                CREATE TABLE %s (
                    row_id integer,
                    ts_to_varchar timestamp(9),
                    varchar_to_ts varchar,
                    timestamp_row_to_row ROW(ts2str timestamp(9), str2ts varchar, ts2date timestamp(9)),
                    timestamp_list_to_list ARRAY(ROW(ts2str timestamp(9), str2ts varchar, ts2date timestamp(9))),
                    timestamp_map_to_map MAP(integer, ROW(ts2str timestamp(9), str2ts varchar, ts2date timestamp(9))),
                    id bigint)
                WITH (format = '%s', partitioned_by = ARRAY['id'])
                """.formatted(tableName, format.name()));
        try {
            assertUpdate(
                    nanosSession,
                    """
                    INSERT INTO %s VALUES
                        (1, TIMESTAMP '2023-01-02 03:04:05.123499000', '2023-01-02 03:04:05.123499000',
                            ROW(TIMESTAMP '2023-01-02 03:04:05.123499000', '2023-01-02 03:04:05.123499000', TIMESTAMP '2023-01-02 03:04:05.123499000'),
                            ARRAY[ROW(TIMESTAMP '2023-01-02 03:04:05.123499000', '2023-01-02 03:04:05.123499000', TIMESTAMP '2023-01-02 03:04:05.123499000')],
                            map(ARRAY[1], ARRAY[ROW(TIMESTAMP '2023-01-02 03:04:05.123499000', '2023-01-02 03:04:05.123499000', TIMESTAMP '2023-01-02 03:04:05.123499000')]),
                            1),
                        (2, TIMESTAMP '2023-01-02 03:04:05.123500000', '2023-01-02 03:04:05.123500000',
                            ROW(TIMESTAMP '2023-01-02 03:04:05.123500000', '2023-01-02 03:04:05.123500000', TIMESTAMP '2023-01-02 03:04:05.123500000'),
                            ARRAY[ROW(TIMESTAMP '2023-01-02 03:04:05.123500000', '2023-01-02 03:04:05.123500000', TIMESTAMP '2023-01-02 03:04:05.123500000')],
                            map(ARRAY[2], ARRAY[ROW(TIMESTAMP '2023-01-02 03:04:05.123500000', '2023-01-02 03:04:05.123500000', TIMESTAMP '2023-01-02 03:04:05.123500000')]),
                            1),
                        (3, TIMESTAMP '2023-01-02 03:04:05.123456789', '2023-01-02 03:04:05.123456789',
                            ROW(TIMESTAMP '2023-01-02 03:04:05.123456789', '2023-01-02 03:04:05.123456789', TIMESTAMP '2023-01-02 03:04:05.123456789'),
                            ARRAY[ROW(TIMESTAMP '2023-01-02 03:04:05.123456789', '2023-01-02 03:04:05.123456789', TIMESTAMP '2023-01-02 03:04:05.123456789')],
                            map(ARRAY[3], ARRAY[ROW(TIMESTAMP '2023-01-02 03:04:05.123456789', '2023-01-02 03:04:05.123456789', TIMESTAMP '2023-01-02 03:04:05.123456789')]),
                            1),
                        (4, TIMESTAMP '2023-01-02 03:04:05.123499999', '2023-01-02 03:04:05.123499999',
                            ROW(TIMESTAMP '2023-01-02 03:04:05.123499999', '2023-01-02 03:04:05.123499999', TIMESTAMP '2023-01-02 03:04:05.123499999'),
                            ARRAY[ROW(TIMESTAMP '2023-01-02 03:04:05.123499999', '2023-01-02 03:04:05.123499999', TIMESTAMP '2023-01-02 03:04:05.123499999')],
                            map(ARRAY[4], ARRAY[ROW(TIMESTAMP '2023-01-02 03:04:05.123499999', '2023-01-02 03:04:05.123499999', TIMESTAMP '2023-01-02 03:04:05.123499999')]),
                            1)
                    """.formatted(tableName),
                    4);
            replaceTableColumns(tableName, Map.of(
                    "ts_to_varchar", HiveType.HIVE_STRING,
                    "varchar_to_ts", HiveType.HIVE_TIMESTAMP,
                    "timestamp_row_to_row", HiveType.valueOf("struct<ts2str:string,str2ts:timestamp,ts2date:date>"),
                    "timestamp_list_to_list", HiveType.valueOf("array<struct<ts2str:string,str2ts:timestamp,ts2date:date>>"),
                    "timestamp_map_to_map", HiveType.valueOf("map<int,struct<ts2str:string,str2ts:timestamp,ts2date:date>>")));

            // Verify exact precision and rounding boundaries for flat + nested (ROW, ARRAY, MAP) coercions:
            // TIMESTAMP -> STRING preserves full stored precision, while STRING -> TIMESTAMP rounds to session timestamp_precision
            List<String> expectedStrings = List.of(
                    "2023-01-02 03:04:05.123499",
                    "2023-01-02 03:04:05.1235",
                    "2023-01-02 03:04:05.123456789",
                    "2023-01-02 03:04:05.123499999");
            Map<String, List<LocalDateTime>> expectedTsByPrecision = Map.of(
                    "MILLISECONDS", List.of(
                            LocalDateTime.of(2023, 1, 2, 3, 4, 5, 123_000_000),
                            LocalDateTime.of(2023, 1, 2, 3, 4, 5, 124_000_000),
                            LocalDateTime.of(2023, 1, 2, 3, 4, 5, 123_000_000),
                            LocalDateTime.of(2023, 1, 2, 3, 4, 5, 123_000_000)),
                    "MICROSECONDS", List.of(
                            LocalDateTime.of(2023, 1, 2, 3, 4, 5, 123_499_000),
                            LocalDateTime.of(2023, 1, 2, 3, 4, 5, 123_500_000),
                            LocalDateTime.of(2023, 1, 2, 3, 4, 5, 123_457_000),
                            LocalDateTime.of(2023, 1, 2, 3, 4, 5, 123_500_000)),
                    "NANOSECONDS", List.of(
                            LocalDateTime.of(2023, 1, 2, 3, 4, 5, 123_499_000),
                            LocalDateTime.of(2023, 1, 2, 3, 4, 5, 123_500_000),
                            LocalDateTime.of(2023, 1, 2, 3, 4, 5, 123_456_789),
                            LocalDateTime.of(2023, 1, 2, 3, 4, 5, 123_499_999)));

            for (String precision : List.of("MILLISECONDS", "MICROSECONDS", "NANOSECONDS")) {
                Session precisionSession = Session.builder(getSession())
                        .setCatalogSessionProperty("hive", "timestamp_precision", precision)
                        .build();
                MaterializedResult result = computeActual(
                        precisionSession,
                        """
                        SELECT
                            row_id,
                            ts_to_varchar,
                            varchar_to_ts,
                            timestamp_row_to_row.ts2str,
                            timestamp_row_to_row.str2ts,
                            timestamp_row_to_row.ts2date,
                            timestamp_list_to_list[1].ts2str,
                            timestamp_list_to_list[1].str2ts,
                            timestamp_list_to_list[1].ts2date,
                            timestamp_map_to_map[row_id].ts2str,
                            timestamp_map_to_map[row_id].str2ts,
                            timestamp_map_to_map[row_id].ts2date
                        FROM %s
                        ORDER BY row_id
                        """.formatted(tableName));

                List<LocalDateTime> expectedTimestamps = expectedTsByPrecision.get(precision);
                assertThat(result.getRowCount()).isEqualTo(expectedStrings.size());
                for (int i = 0; i < expectedStrings.size(); i++) {
                    List<Object> row = result.getMaterializedRows().get(i).getFields();
                    String expectedStr = expectedStrings.get(i);
                    LocalDateTime expectedTs = expectedTimestamps.get(i);
                    assertThat(row.get(1)).as("flat ts_to_varchar %s %s row %d", format, precision, i + 1).isEqualTo(expectedStr);
                    assertThat(row.get(2)).as("flat varchar_to_ts %s %s row %d", format, precision, i + 1).isEqualTo(expectedTs);
                    assertThat(row.get(3)).as("row ts2str %s %s row %d", format, precision, i + 1).isEqualTo(expectedStr);
                    assertThat(row.get(4)).as("row str2ts %s %s row %d", format, precision, i + 1).isEqualTo(expectedTs);
                    assertThat(row.get(5)).as("row ts2date %s %s row %d", format, precision, i + 1).isEqualTo(LocalDate.of(2023, 1, 2));
                    assertThat(row.get(6)).as("list ts2str %s %s row %d", format, precision, i + 1).isEqualTo(expectedStr);
                    assertThat(row.get(7)).as("list str2ts %s %s row %d", format, precision, i + 1).isEqualTo(expectedTs);
                    assertThat(row.get(8)).as("list ts2date %s %s row %d", format, precision, i + 1).isEqualTo(LocalDate.of(2023, 1, 2));
                    assertThat(row.get(9)).as("map ts2str %s %s row %d", format, precision, i + 1).isEqualTo(expectedStr);
                    assertThat(row.get(10)).as("map str2ts %s %s row %d", format, precision, i + 1).isEqualTo(expectedTs);
                    assertThat(row.get(11)).as("map ts2date %s %s row %d", format, precision, i + 1).isEqualTo(LocalDate.of(2023, 1, 2));
                }
            }
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    private void replaceTableColumns(String tableName, Map<String, HiveType> newTypes)
    {
        HiveMetastore metastore = getConnectorService(getDistributedQueryRunner(), HiveMetastoreFactory.class)
                .createMetastore(Optional.empty());
        String schema = getSession().getSchema().orElseThrow();
        Table existing = metastore.getTable(schema, tableName).orElseThrow();
        List<Column> updatedColumns = existing.getDataColumns().stream()
                .map(column -> newTypes.containsKey(column.getName())
                        ? new Column(column.getName(), newTypes.get(column.getName()), column.getComment(), column.getProperties())
                        : column)
                .collect(toImmutableList());
        Table updated = Table.builder(existing)
                .setDataColumns(updatedColumns)
                .build();
        metastore.replaceTable(schema, tableName, updated, NO_PRIVILEGES, Map.of());
    }
}
