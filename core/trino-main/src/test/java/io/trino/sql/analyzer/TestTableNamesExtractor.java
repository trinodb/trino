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
package io.trino.sql.analyzer;

import io.trino.Session;
import io.trino.metadata.QualifiedObjectName;
import io.trino.sql.parser.SqlParser;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.trino.sql.analyzer.TableNamesExtractor.extractTableNames;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;

final class TestTableNamesExtractor
{
    private static final SqlParser SQL_PARSER = new SqlParser();
    private static final Session SESSION = testSessionBuilder()
            .setCatalog("c")
            .setSchema("s")
            .build();

    @Test
    void testQuery()
    {
        assertThat(extract("SELECT * FROM a JOIN other.b USING (x) WHERE x IN (SELECT x FROM d.e.f)"))
                .containsExactlyInAnyOrder("c.s.a", "c.other.b", "d.e.f");
    }

    @Test
    void testWithQuery()
    {
        // an unqualified name might refer to a WITH query, but a qualified one cannot
        assertThat(extract("WITH a AS (SELECT * FROM b) SELECT * FROM a, s.a"))
                .containsExactlyInAnyOrder("c.s.b", "c.s.a");
    }

    @Test
    void testVersion()
    {
        assertThat(extract("SELECT * FROM a FOR VERSION AS OF 1, b FOR TIMESTAMP AS OF TIMESTAMP '2026-01-01 00:00:00', d"))
                .containsExactly("c.s.d");
    }

    @Test
    void testDataModificationTarget()
    {
        assertThat(extract("INSERT INTO a @ main SELECT * FROM b")).containsExactly("c.s.b");
        assertThat(extract("DELETE FROM a @ main WHERE x IN (SELECT x FROM b)")).containsExactly("c.s.b");
        assertThat(extract("UPDATE a @ main SET x = 1 WHERE x IN (SELECT x FROM b)")).containsExactly("c.s.b");
        assertThat(extract("MERGE INTO a @ main USING b ON a.x = b.x WHEN MATCHED THEN DELETE")).containsExactly("c.s.b");
    }

    private static List<String> extract(@Language("SQL") String sql)
    {
        return extractTableNames(SESSION, SQL_PARSER.createStatement(sql)).stream()
                .map(QualifiedObjectName::toString)
                .toList();
    }
}
