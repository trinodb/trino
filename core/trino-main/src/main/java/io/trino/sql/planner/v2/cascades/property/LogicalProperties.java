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
package io.trino.sql.planner.v2.cascades.property;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * What is true of the rows a group produces, whichever of its expressions produces them. No observation of a running
 * query can change this, unlike a {@link RowEstimate}.
 *
 * @param outputSymbols the symbols the group produces
 * @param constraints what is known about the values of those symbols
 * @param atMostOneRow whether the group can never produce more than one row
 */
public record LogicalProperties(SymbolSet outputSymbols, RowConstraints constraints, boolean atMostOneRow)
{
    public LogicalProperties
    {
        requireNonNull(outputSymbols, "outputSymbols is null");
        requireNonNull(constraints, "constraints is null");
    }

    /**
     * Combines the properties of two groups that turned out to produce the same rows. Everything
     * known about either group holds for both.
     */
    LogicalProperties merge(LogicalProperties other)
    {
        checkArgument(outputSymbols.equals(other.outputSymbols), "groups have different output symbols: %s and %s", outputSymbols, other.outputSymbols);
        return new LogicalProperties(outputSymbols, constraints.and(other.constraints), atMostOneRow || other.atMostOneRow);
    }
}
