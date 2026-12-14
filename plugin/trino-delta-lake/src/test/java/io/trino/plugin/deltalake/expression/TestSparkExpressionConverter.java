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

import com.google.common.collect.ImmutableSet;
import io.trino.plugin.deltalake.expression.SparkExpressionConverter.ColumnReferenceCollector;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;

import static io.trino.testing.InterfaceTestUtils.assertAllMethodsOverridden;

final class TestSparkExpressionConverter
{
    @Test
    void testEverythingImplementedInColumnReferenceCollector()
            throws Exception
    {
        assertAllMethodsOverridden(SparkExpressionTreeVisitor.class, ColumnReferenceCollector.class, ImmutableSet.<Method>builder()
                .add(SparkExpressionTreeVisitor.class.getMethod("process", SparkExpression.class, Object.class))
                .add(SparkExpressionTreeVisitor.class.getDeclaredMethod("visitBooleanLiteral", BooleanLiteral.class, Object.class))
                .add(SparkExpressionTreeVisitor.class.getDeclaredMethod("visitLongLiteral", LongLiteral.class, Object.class))
                .add(SparkExpressionTreeVisitor.class.getDeclaredMethod("visitNullLiteral", NullLiteral.class, Object.class))
                .add(SparkExpressionTreeVisitor.class.getDeclaredMethod("visitStringLiteral", StringLiteral.class, Object.class))
                .build());
    }
}
