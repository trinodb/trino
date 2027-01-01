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
package io.trino.sql.planner.v2.cascades.operator;

import com.google.common.collect.ImmutableList;
import it.unimi.dsi.fastutil.ints.IntImmutableList;

import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * Returns the rows of all inputs.
 *
 * @param output the output symbols
 * @param inputSymbols for each input, the symbols that become the output symbols, in the same order
 * @param singleCatalog whether every table below this operator is in the same catalog, so that one
 *         stage can scan all of them
 */
public record LogicalUnion(IntImmutableList output, List<IntImmutableList> inputSymbols, boolean singleCatalog)
        implements LogicalOperator
{
    public LogicalUnion
    {
        requireNonNull(output, "output is null");
        inputSymbols = ImmutableList.copyOf(inputSymbols);
        inputSymbols.forEach(input -> checkArgument(input.size() == output.size(), "input and output have a different number of symbols"));
    }
}
