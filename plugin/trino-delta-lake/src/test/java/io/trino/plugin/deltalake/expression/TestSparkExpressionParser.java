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

package io.trino.plugin.deltalake.expression;

import io.trino.plugin.deltalake.expression.ArithmeticBinaryExpression.Operator;
import org.junit.jupiter.api.Test;

import static io.trino.plugin.deltalake.expression.SparkExpressionParser.createExpression;
import static io.trino.plugin.deltalake.expression.SparkExpressionParser.getReferencedColumnNames;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestSparkExpressionParser
{
    @Test
    public void testStringLiteral()
    {
        assertStringLiteral("''", "");
        assertStringLiteral("'abc'", "abc");
        assertStringLiteral("'NULL'", "NULL");

        assertStringLiteral("'あ'", "あ");
        assertStringLiteral("'\\u3042'", "あ");
        assertStringLiteral("'👍'", "👍");
        assertStringLiteral("'\\U0001F44D'", "👍");

        assertStringLiteral("'a''quote'", "a'quote");
        assertStringLiteral("\"double-quote\"", "double-quote");
        assertStringLiteral("\"a\"\"double-quote\"", "a\"double-quote");
    }

    @Test
    public void testUnsupportedStringLiteral()
    {
        // r prefix is unsupported
        assertParseFailure("r'raw literal'", "extraneous input ''raw literal'' expecting <EOF>");
        assertParseFailure("r\"'\\n' represents newline character.\"", "extraneous input '\"'\\n' represents newline character.\"' expecting <EOF>");

        // Spark allows spaces after 'r' for raw literals
        assertParseFailure("r 'a space after prefix'", "extraneous input ''a space after prefix'' expecting <EOF>");
        assertParseFailure("r  'two spaces after prefix'", "extraneous input ''two spaces after prefix'' expecting <EOF>");
    }

    @Test
    public void testArithmeticBinary()
    {
        assertThat(createExpression("a + b * c")).isEqualTo(new ArithmeticBinaryExpression(
                Operator.ADD,
                new Identifier("a"),
                new ArithmeticBinaryExpression(Operator.MULTIPLY, new Identifier("b"), new Identifier("c"))));

        assertThat(createExpression("a * b + c")).isEqualTo(new ArithmeticBinaryExpression(
                Operator.ADD,
                new ArithmeticBinaryExpression(Operator.MULTIPLY, new Identifier("a"), new Identifier("b")),
                new Identifier("c")));
    }

    @Test
    public void testReferencedColumnNames()
    {
        assertThat(getReferencedColumnNames("a > 0")).containsExactly("a");
        assertThat(getReferencedColumnNames("a = b AND c NOT BETWEEN d AND 10 OR e & 1 = 0")).containsExactlyInAnyOrder("a", "b", "c", "d", "e");
        assertThat(getReferencedColumnNames("`a b` > 'c'")).containsExactly("a b");
        assertThat(getReferencedColumnNames("`a.b` > 0 AND `c,d` > 0 AND `e``f` > 0")).containsExactlyInAnyOrder("a.b", "c,d", "e`f");
        assertThat(getReferencedColumnNames("a < a + 1")).containsExactly("a");
        assertThat(getReferencedColumnNames("1 = 1")).isEmpty();
        assertThat(getReferencedColumnNames("NOT a IS NULL AND b IN (c, 1) AND d LIKE e")).containsExactlyInAnyOrder("a", "b", "c", "d", "e");
        assertThat(getReferencedColumnNames("a = greatest(b, abs(c))")).containsExactlyInAnyOrder("a", "b", "c");

        assertThatThrownBy(() -> getReferencedColumnNames("a RLIKE '^x'"))
                .isInstanceOf(ParsingException.class);
        assertThatThrownBy(() -> getReferencedColumnNames("a.b > 0"))
                .isInstanceOf(ParsingException.class);
        assertThatThrownBy(() -> getReferencedColumnNames("é > 0"))
                .isInstanceOf(ParsingException.class);
    }

    private static void assertStringLiteral(String sparkExpression, String expected)
    {
        SparkExpression expression = createExpression(sparkExpression);
        assertThat(expression).isEqualTo(new StringLiteral(expected));
    }

    private static void assertParseFailure(String sparkExpression, String reason)
    {
        assertThatThrownBy(() -> createExpression(sparkExpression))
                .hasMessage("Cannot parse Spark expression [%s]: %s", sparkExpression, reason);
    }
}
