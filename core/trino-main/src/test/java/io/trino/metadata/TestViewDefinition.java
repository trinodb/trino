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
package io.trino.metadata;

import com.google.common.collect.ImmutableList;
import io.trino.spi.connector.CatalogSchemaName;
import io.trino.spi.connector.MaterializedViewFreshness.SourceView;
import io.trino.spi.security.Identity;
import io.trino.sql.parser.SqlParser;
import io.trino.sql.tree.Query;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;

public class TestViewDefinition
{
    private static final SqlParser SQL_PARSER = new SqlParser();
    private static final QualifiedObjectName NAME = new QualifiedObjectName("catalog", "schema", "view");
    private static final List<ViewColumn> COLUMNS = ImmutableList.of(new ViewColumn("value", BIGINT.getTypeId(), Optional.empty()));

    @Test
    public void testFingerprintIsStable()
    {
        assertThat(view("SELECT 1 AS value").fingerprint()).isEqualTo(view("SELECT 1 AS value").fingerprint());
    }

    @Test
    public void testFingerprintChangesWithEachDefinitionField()
    {
        String base = view("SELECT 1 AS value").fingerprint();

        assertThat(view("SELECT 2 AS value").fingerprint()).isNotEqualTo(base);
        assertThat(definition("SELECT 1 AS value", Optional.of("other"), Optional.empty(), COLUMNS, Optional.empty(), ImmutableList.of()).fingerprint()).isNotEqualTo(base);
        assertThat(definition("SELECT 1 AS value", Optional.of("catalog"), Optional.of("schema"), COLUMNS, Optional.empty(), ImmutableList.of()).fingerprint()).isNotEqualTo(base);
        assertThat(definition("SELECT 1 AS value", Optional.empty(), Optional.empty(), COLUMNS, Optional.of(Identity.ofUser("owner")), ImmutableList.of()).fingerprint()).isNotEqualTo(base);
        assertThat(definition("SELECT 1 AS value", Optional.empty(), Optional.empty(), COLUMNS, Optional.empty(), ImmutableList.of(new CatalogSchemaName("catalog", "schema"))).fingerprint()).isNotEqualTo(base);
        assertThat(definition("SELECT 1 AS value", Optional.empty(), Optional.empty(), ImmutableList.of(new ViewColumn("other", BIGINT.getTypeId(), Optional.empty())), Optional.empty(), ImmutableList.of()).fingerprint()).isNotEqualTo(base);
        assertThat(definition("SELECT 1 AS value", Optional.empty(), Optional.empty(), ImmutableList.of(new ViewColumn("value", VARCHAR.getTypeId(), Optional.empty())), Optional.empty(), ImmutableList.of()).fingerprint()).isNotEqualTo(base);
    }

    @Test
    public void testFingerprintFieldsDoNotShiftBetweenEachOther()
    {
        // The same characters split differently across fields must not hash equally
        String first = definition("SELECT 1 AS value", Optional.of("ab"), Optional.of("c"), COLUMNS, Optional.empty(), ImmutableList.of()).fingerprint();
        String second = definition("SELECT 1 AS value", Optional.of("a"), Optional.of("bc"), COLUMNS, Optional.empty(), ImmutableList.of()).fingerprint();
        assertThat(first).isNotEqualTo(second);
    }

    @Test
    public void testFingerprintIgnoresComment()
    {
        ViewDefinition withComment = new ViewDefinition("SELECT 1 AS value", Optional.empty(), Optional.empty(), COLUMNS, Optional.of("a comment"), Optional.empty(), ImmutableList.of());
        assertThat(withComment.fingerprint()).isEqualTo(view("SELECT 1 AS value").fingerprint());
    }

    @Test
    public void testNumericVersionChangeKeepsVersionlessFingerprint()
    {
        String older = "SELECT value FROM t FOR VERSION AS OF 123";
        String newer = "SELECT value FROM t FOR VERSION AS OF 4567";

        assertThat(view(older).fingerprint()).isNotEqualTo(view(newer).fingerprint());
        assertThat(versionless(older)).isPresent();
        assertThat(versionless(older)).isEqualTo(versionless(newer));
    }

    @Test
    public void testOtherChangeChangesVersionlessFingerprint()
    {
        String base = "SELECT value FROM t FOR VERSION AS OF 123";

        assertThat(versionless(base)).isNotEqualTo(versionless("SELECT value + 10 AS value FROM t FOR VERSION AS OF 123"));
        assertThat(versionless(base)).isNotEqualTo(versionless("SELECT value FROM other FOR VERSION AS OF 123"));
        assertThat(versionless(base)).isNotEqualTo(versionless("SELECT value FROM t FOR VERSION AS OF 123 WHERE value > 0"));
    }

    @Test
    public void testSameDigitsOutsideVersionAreNotReplaced()
    {
        // The literal is located by position, not by text, so identical digits elsewhere still count as a change
        String base = "SELECT value FROM t FOR VERSION AS OF 1 WHERE value = 1";

        assertThat(versionless(base)).isEqualTo(versionless("SELECT value FROM t FOR VERSION AS OF 2 WHERE value = 1"));
        assertThat(versionless(base)).isNotEqualTo(versionless("SELECT value FROM t FOR VERSION AS OF 1 WHERE value = 2"));
        assertThat(versionless(base)).isNotEqualTo(versionless("SELECT value FROM t FOR VERSION AS OF 2 WHERE value = 2"));
    }

    @Test
    public void testSameDigitsInStringAreNotReplaced()
    {
        String base = "SELECT '123' AS value FROM t FOR VERSION AS OF 123";

        assertThat(versionless(base)).isEqualTo(versionless("SELECT '123' AS value FROM t FOR VERSION AS OF 456"));
        assertThat(versionless(base)).isNotEqualTo(versionless("SELECT '456' AS value FROM t FOR VERSION AS OF 123"));
    }

    @Test
    public void testMultilineDefinition()
    {
        String older = "SELECT\n    value\nFROM t\n    FOR VERSION AS OF 123\nWHERE value > 0";
        String newer = "SELECT\n    value\nFROM t\n    FOR VERSION AS OF 456\nWHERE value > 0";
        String changed = "SELECT\n    value\nFROM t\n    FOR VERSION AS OF 456\nWHERE value > 1";

        assertThat(versionless(older)).isPresent();
        assertThat(versionless(older)).isEqualTo(versionless(newer));
        assertThat(versionless(older)).isNotEqualTo(versionless(changed));
    }

    @Test
    public void testWindowsLineEndings()
    {
        String older = "SELECT\r\n    value\r\nFROM t\r\n    FOR VERSION AS OF 123";
        String newer = "SELECT\r\n    value\r\nFROM t\r\n    FOR VERSION AS OF 456";

        assertThat(versionless(older)).isPresent();
        assertThat(versionless(older)).isEqualTo(versionless(newer));
    }

    @Test
    public void testNonBasicMultilingualPlaneCharactersBeforeVersion()
    {
        // The emoji is a surrogate pair, so a column counted in UTF-16 chars would be off by one
        String older = "SELECT '\uD83D\uDE00\uD83D\uDE00' AS label, value FROM t FOR VERSION AS OF 123";
        String newer = "SELECT '\uD83D\uDE00\uD83D\uDE00' AS label, value FROM t FOR VERSION AS OF 456";
        String changed = "SELECT '\uD83D\uDE01\uD83D\uDE00' AS label, value FROM t FOR VERSION AS OF 456";

        assertThat(versionless(older)).isPresent();
        assertThat(versionless(older)).isEqualTo(versionless(newer));
        assertThat(versionless(older)).isNotEqualTo(versionless(changed));
    }

    @Test
    public void testNonBasicMultilingualPlaneCharactersOnPreviousLine()
    {
        String older = "SELECT '\uD83D\uDE00' AS label,\n value FROM t FOR VERSION AS OF 123";
        String newer = "SELECT '\uD83D\uDE00' AS label,\n value FROM t FOR VERSION AS OF 456";

        assertThat(versionless(older)).isPresent();
        assertThat(versionless(older)).isEqualTo(versionless(newer));
    }

    @Test
    public void testNoVersionlessFingerprintWithoutVersionPeriod()
    {
        assertThat(versionless("SELECT value FROM t")).isEmpty();
    }

    @Test
    public void testNoVersionlessFingerprintForTimestampPeriod()
    {
        assertThat(versionless("SELECT value FROM t FOR TIMESTAMP AS OF TIMESTAMP '2024-01-01 00:00:00 UTC'")).isEmpty();
    }

    @Test
    public void testNoVersionlessFingerprintForNonLiteralVersion()
    {
        assertThat(versionless("SELECT value FROM t FOR VERSION AS OF CAST(123 AS BIGINT)")).isEmpty();
        assertThat(versionless("SELECT value FROM t FOR VERSION AS OF 'snapshot'")).isEmpty();
    }

    @Test
    public void testNoVersionlessFingerprintForMultiplePeriods()
    {
        assertThat(versionless("SELECT a.value FROM t FOR VERSION AS OF 1 a JOIN t FOR VERSION AS OF 2 b ON a.value = b.value")).isEmpty();
    }

    @Test
    public void testVersionlessFingerprintWithOnePeriodAndUnpinnedTable()
    {
        assertThat(versionless("SELECT value FROM t FOR VERSION AS OF 1 UNION ALL SELECT value FROM u")).isPresent();
    }

    @Test
    public void testSourceViewWithoutQuery()
    {
        SourceView sourceView = view("SELECT value FROM t FOR VERSION AS OF 123").sourceView(NAME, Optional.empty());

        assertThat(sourceView.fingerprintWithoutVersion()).isEmpty();
        assertThat(sourceView.name()).isEqualTo(NAME.asCatalogSchemaTableName());
        assertThat(sourceView.materialized()).isFalse();
        assertThat(sourceView.fingerprint()).isEqualTo(view("SELECT value FROM t FOR VERSION AS OF 123").fingerprint());
    }

    private static Optional<String> versionless(String sql)
    {
        Query query = (Query) SQL_PARSER.createStatement(sql);
        return view(sql).sourceView(NAME, Optional.of(query)).fingerprintWithoutVersion();
    }

    private static ViewDefinition view(String sql)
    {
        return definition(sql, Optional.empty(), Optional.empty(), COLUMNS, Optional.empty(), ImmutableList.of());
    }

    private static ViewDefinition definition(
            String sql,
            Optional<String> catalog,
            Optional<String> schema,
            List<ViewColumn> columns,
            Optional<Identity> runAsIdentity,
            List<CatalogSchemaName> path)
    {
        return new ViewDefinition(sql, catalog, schema, columns, Optional.empty(), runAsIdentity, path);
    }
}
