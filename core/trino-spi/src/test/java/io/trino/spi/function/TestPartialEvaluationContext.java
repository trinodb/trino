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
package io.trino.spi.function;

import io.trino.spi.expression.Constant;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.Set;

import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BOXED_NULLABLE;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestPartialEvaluationContext
{
    @Test
    void testRemainingSignatureAndConvention()
    {
        BoundSignature signature = new BoundSignature(
                new CatalogSchemaFunctionName("system", "builtin", "test_fn"),
                BIGINT,
                List.of(VARCHAR, BIGINT, VARCHAR));
        InvocationConvention convention = new InvocationConvention(
                List.of(NEVER_NULL, BOXED_NULLABLE, NEVER_NULL),
                FAIL_ON_NULL,
                true,
                true);

        BoundSignature remainingSignature = PartialEvaluationContext.remainingSignature(signature, 0, 2);
        assertThat(remainingSignature.getName()).isEqualTo(signature.getName());
        assertThat(remainingSignature.getReturnType()).isEqualTo(BIGINT);
        assertThat(remainingSignature.getArgumentTypes()).containsExactly(BIGINT);

        InvocationConvention remainingConvention = PartialEvaluationContext.remainingConvention(convention, Set.of(0, 2));
        assertThat(remainingConvention.getArgumentConventions()).containsExactly(BOXED_NULLABLE);
        assertThat(remainingConvention.getReturnConvention()).isEqualTo(FAIL_ON_NULL);
        assertThat(remainingConvention.supportsSession()).isTrue();
        assertThat(remainingConvention.supportsInstanceFactory()).isTrue();
    }

    @Test
    void testContextAccessorsAndValidation()
    {
        Constant value = new Constant(42L, BIGINT);
        PartialEvaluationContext context = new PartialEvaluationContext(List.of(Optional.empty(), Optional.of(value)));

        assertThat(context.isConstant(0)).isFalse();
        assertThat(context.isConstant(1)).isTrue();
        assertThat(context.getConstant(0)).isEmpty();
        assertThat(context.getConstant(1)).contains(value);

        assertThatThrownBy(() -> new PartialEvaluationResult.Identity(-1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new PartialEvaluationResult.PartiallyEvaluated(Set.of(), "state", false))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new PartialEvaluationResult.PartiallyEvaluated(Set.of(-1), "state", false))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
