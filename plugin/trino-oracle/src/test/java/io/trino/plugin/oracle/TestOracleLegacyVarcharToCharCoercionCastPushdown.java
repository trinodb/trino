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
package io.trino.plugin.oracle;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.plugin.jdbc.BaseJdbcCastPushdownTest.CastTestCase;
import io.trino.plugin.jdbc.CastDataTypeTestTable;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.QueryRunner;
import io.trino.testing.sql.SqlExecutor;
import io.trino.testing.sql.TestTable;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;

import static java.util.Arrays.asList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestOracleLegacyVarcharToCharCoercionCastPushdown
        extends AbstractTestQueryFramework
{
    // With the deprecated varchar-to-char coercion direction the engine emits the char -> varchar cast as
    // $legacy_char_to_varchar_cast, which re-pads the value to the char type length in code points. Oracle's
    // CAST(CHAR AS VARCHAR2) instead keeps the column's blank padding in bytes, so for multibyte data the two
    // disagree. The cast is therefore not pushed down and the engine evaluates it.
    private static final List<CastTestCase> LEGACY_CHAR_TO_VARCHAR_CASTS = ImmutableList.<CastTestCase>builder()
            .add(new CastTestCase("c_char_10", "varchar(50)", "c_varchar_50"))
            .add(new CastTestCase("c_char_50", "varchar(50)", "c_varchar_50"))
            .add(new CastTestCase("c_char_501", "varchar(50)", "c_varchar_50"))
            .add(new CastTestCase("c_char_520", "varchar(50)", "c_varchar_50"))
            .add(new CastTestCase("c_nchar_10", "varchar(50)", "c_varchar_50"))
            .add(new CastTestCase("c_char_unicode", "varchar(50)", "c_varchar_50"))
            .add(new CastTestCase("c_nchar_unicode", "varchar(50)", "c_varchar_50"))
            .build();

    private TestingOracleServer oracleServer;
    private CastDataTypeTestTable left;
    private CastDataTypeTestTable right;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        oracleServer = closeAfterClass(TestingOracleServer.createShared());
        return OracleQueryRunner.builder(oracleServer)
                .addConnectorProperties(ImmutableMap.<String, String>builder()
                        .put("jdbc-types-mapped-to-varchar", "interval year(2) to month, timestamp(6) with local time zone")
                        .put("join-pushdown.enabled", "true")
                        .put("join-pushdown.strategy", "EAGER")
                        .buildOrThrow())
                .addExtraProperty("deprecated.legacy-varchar-to-char-coercion", "true")
                .build();
    }

    @BeforeAll
    public void setup()
    {
        left = closeAfterClass(CastDataTypeTestTable.create(3)
                .addColumn("id", "number(10)", asList(11, 12, 13))
                .addColumn("c_char_10", "char(10)", asList("'India'", "'Poland'", null))
                .addColumn("c_char_50", "char(50)", asList("'India'", "'Poland'", null))
                .addColumn("c_char_501", "char(501)", asList("'India'", "'Poland'", null))
                .addColumn("c_char_520", "char(520)", asList("'India'", "'Poland'", null))
                .addColumn("c_nchar_10", "nchar(10)", asList("N'India'", "N'Poland'", null))
                .addColumn("c_varchar_50", "varchar2(50)", asList("'India'", "'Poland'", null))
                .addColumn("c_char_unicode", "char(20)", asList("'攻殻機動隊'", "'😂'", null))
                .addColumn("c_nchar_unicode", "nchar(20)", asList("'攻殻機動隊'", "'😂'", null))
                .execute(onRemoteDatabase(), "left_table_"));

        right = closeAfterClass(CastDataTypeTestTable.create(3)
                .addColumn("id", "number(10)", asList(21, 22, 23))
                .addColumn("c_varchar_50", "varchar2(50)", asList("'India'", "'France'", null))
                .execute(onRemoteDatabase(), "right_table_"));
    }

    @ParameterizedTest
    @MethodSource("legacyCharToVarcharCasts")
    public void testProjectionPushdownWithUnsupportedLegacyCharToVarcharCast(CastTestCase testCase)
    {
        assertThat(query("SELECT CAST(%s AS %s) FROM %s".formatted(testCase.sourceColumn(), testCase.castType(), left.getName())))
                .isNotFullyPushedDown(ProjectNode.class);
    }

    @ParameterizedTest
    @MethodSource("legacyCharToVarcharCasts")
    public void testJoinPushdownWithUnsupportedLegacyCharToVarcharCast(CastTestCase testCase)
    {
        assertThat(query("SELECT l.id FROM %s l JOIN %s r ON CAST(l.%s AS %s) = r.%s".formatted(left.getName(), right.getName(), testCase.sourceColumn(), testCase.castType(), testCase.targetColumn())))
                .joinIsNotFullyPushedDown();
    }

    @Test
    public void testCharToVarcharCastPushdownWithMultibyteData()
    {
        try (TestTable table = new TestTable(onRemoteDatabase(), "test_multibyte_char_cast", "(c char(10))", List.of("UNISTR('\\00E9\\00E9')"))) {
            assertThat(query("SELECT CAST(c AS varchar(20)) FROM " + table.getName()))
                    .hasCorrectResultsRegardlessOfPushdown();
        }
    }

    private static List<CastTestCase> legacyCharToVarcharCasts()
    {
        return LEGACY_CHAR_TO_VARCHAR_CASTS;
    }

    private SqlExecutor onRemoteDatabase()
    {
        return new SqlExecutor()
        {
            @Override
            public boolean supportsMultiRowInsert()
            {
                return false;
            }

            @Override
            public void execute(String sql)
            {
                oracleServer.execute(sql);
            }
        };
    }
}
