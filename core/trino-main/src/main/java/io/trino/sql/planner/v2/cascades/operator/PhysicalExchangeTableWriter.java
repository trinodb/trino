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

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * Writes rows after sending them to other tasks. The exchange is below the writer, so unlike a
 * {@link RemoteExchangeOperator}, this does not run in the stage of its consumer.
 */
public record PhysicalExchangeTableWriter(LogicalTableWriter writer)
        implements PhysicalOperator
{
    public PhysicalExchangeTableWriter
    {
        requireNonNull(writer, "writer is null");
        checkArgument(writer.exchange().isPresent(), "writer has no exchange");
    }
}
