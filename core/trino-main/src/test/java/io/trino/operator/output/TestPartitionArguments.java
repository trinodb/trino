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
package io.trino.operator.output;

import com.google.common.collect.ImmutableList;
import io.trino.spi.predicate.NullableValue;
import io.trino.sql.planner.Partitioning;
import io.trino.sql.planner.Partitioning.Translator;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.Symbol;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static org.assertj.core.api.Assertions.assertThat;

public class TestPartitionArguments
{
    private static final Symbol A = new Symbol(BIGINT, "a");
    private static final Symbol B = new Symbol(VARCHAR, "b");
    private static final Symbol C = new Symbol(BIGINT, "c");
    private static final Symbol CONSTANT = new Symbol(BIGINT, "constant");
    private static final NullableValue SEVEN = NullableValue.of(BIGINT, 7L);

    @Test
    public void testChannels()
    {
        // Arguments keep their order
        assertThat(PartitionArguments.create(scheme(ImmutableList.of(C, A), ImmutableList.of(A, B, C), false)))
                .isEqualTo(new PartitionArguments(
                        ImmutableList.of(2, 0),
                        ImmutableList.of(Optional.empty(), Optional.empty()),
                        ImmutableList.of(BIGINT, BIGINT),
                        OptionalInt.empty()));
        assertThat(PartitionArguments.create(scheme(ImmutableList.of(A), ImmutableList.of(B, A), true)))
                .isEqualTo(new PartitionArguments(ImmutableList.of(1), ImmutableList.of(Optional.empty()), ImmutableList.of(BIGINT), OptionalInt.of(1)));
    }

    @Test
    public void testConstants()
    {
        assertThat(PartitionArguments.create(scheme(ImmutableList.of(CONSTANT, B), ImmutableList.of(A, B), true)))
                .isEqualTo(new PartitionArguments(
                        ImmutableList.of(-1, 1),
                        ImmutableList.of(Optional.of(SEVEN), Optional.empty()),
                        ImmutableList.of(BIGINT, VARCHAR),
                        OptionalInt.of(1)));
        // Without a partitioning column, replicated nulls have no channel to read
        assertThat(PartitionArguments.create(scheme(ImmutableList.of(CONSTANT), ImmutableList.of(A, B), true)))
                .isEqualTo(new PartitionArguments(ImmutableList.of(-1), ImmutableList.of(Optional.of(SEVEN)), ImmutableList.of(BIGINT), OptionalInt.empty()));
    }

    // The planner turns a column known to hold one value into a constant argument
    private static PartitioningScheme scheme(List<Symbol> columns, List<Symbol> outputLayout, boolean replicateNulls)
    {
        Partitioning partitioning = Partitioning.create(FIXED_HASH_DISTRIBUTION, columns)
                .translate(new Translator(
                        symbol -> symbol.equals(CONSTANT) ? Optional.empty() : Optional.of(symbol),
                        _ -> Optional.of(SEVEN),
                        _ -> Optional.empty()))
                .orElseThrow();
        return new PartitioningScheme(partitioning, outputLayout, replicateNulls, Optional.empty(), OptionalInt.empty(), OptionalInt.empty());
    }
}
