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
package io.trino.sql.util;

import io.trino.sql.parser.SqlParser;
import io.trino.sql.tree.Identifier;
import io.trino.sql.tree.Node;
import io.trino.sql.tree.NodeLocation;
import io.trino.sql.tree.QualifiedName;
import io.trino.sql.tree.Table;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.trino.sql.util.AstUtils.treeEqual;
import static org.assertj.core.api.Assertions.assertThat;

public class TestAstUtils
{
    private static final SqlParser SQL_PARSER = new SqlParser();

    @Test
    public void testTreeEqualDistinguishesOptionalParts()
    {
        assertTreeEqual("SELECT count(b)", "SELECT count(b)");

        // each pair has the same children, coming from different parts of a node
        assertTreeNotEqual("SELECT count(b)", "SELECT count(*) FILTER (WHERE b)");
        assertTreeNotEqual("SELECT count(*) OVER (w)", "SELECT count(*) OVER (PARTITION BY w)");
        assertTreeNotEqual("SELECT 1 WHERE b", "SELECT 1 HAVING b");
        assertTreeNotEqual(
                "SELECT * FROM t MATCH_RECOGNIZE (ORDER BY v PATTERN (A{2,}) DEFINE A AS true)",
                "SELECT * FROM t MATCH_RECOGNIZE (ORDER BY v PATTERN (A{,2}) DEFINE A AS true)");
        assertTreeNotEqual(
                "SELECT * FROM TABLE(f(input => TABLE(t) PARTITION BY ()))",
                "SELECT * FROM TABLE(f(input => TABLE(t)))");
    }

    @Test
    public void testTreeEqualComparesNonChildAttributes()
    {
        assertTreeEqual("SELECT * FROM a JOIN b USING (x)", "SELECT * FROM a JOIN b USING (x)");
        assertTreeNotEqual("SELECT * FROM a JOIN b USING (x)", "SELECT * FROM a JOIN b USING (y)");
        assertTreeNotEqual("SELECT * FROM a JOIN b USING (x)", "SELECT * FROM a NATURAL JOIN b");
        assertTreeNotEqual(
                "SELECT * FROM t MATCH_RECOGNIZE (ORDER BY v PATTERN (^ A) DEFINE A AS true)",
                "SELECT * FROM t MATCH_RECOGNIZE (ORDER BY v PATTERN ($ A) DEFINE A AS true)");
        assertTreeNotEqual("WITH RECURSIVE t AS (SELECT 1) SELECT * FROM t", "WITH t AS (SELECT 1) SELECT * FROM t");

        Table table = new Table(new NodeLocation(1, 1), QualifiedName.of("t"), Optional.of(new Identifier("b1")));
        assertThat(table.shallowEquals(new Table(new NodeLocation(1, 1), QualifiedName.of("t"), Optional.of(new Identifier("b1"))))).isTrue();
        assertThat(table.shallowEquals(new Table(new NodeLocation(1, 1), QualifiedName.of("t"), Optional.of(new Identifier("b2"))))).isFalse();
        assertThat(table.shallowEquals(new Table(new NodeLocation(1, 1), QualifiedName.of("t"), Optional.empty()))).isFalse();
    }

    private static void assertTreeEqual(String left, String right)
    {
        assertThat(shallowTreeEqual(left, right)).isTrue();
    }

    private static void assertTreeNotEqual(String left, String right)
    {
        assertThat(shallowTreeEqual(left, right)).isFalse();
        assertThat(shallowTreeEqual(right, left)).isFalse();
    }

    private static boolean shallowTreeEqual(String left, String right)
    {
        return treeEqual(
                SQL_PARSER.createStatement(left),
                SQL_PARSER.createStatement(right),
                (Node leftNode, Node rightNode) -> leftNode.shallowEquals(rightNode) ? null : false);
    }
}
