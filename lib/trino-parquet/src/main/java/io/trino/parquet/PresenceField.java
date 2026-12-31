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
package io.trino.parquet;

import org.apache.parquet.column.ColumnDescriptor;

import static java.util.Objects.requireNonNull;

/**
 * Physical leaf column read only for its definition and repetition levels,
 * used to determine parent struct presence when all projected children are absent from the file.
 */
public record PresenceField(int id, ColumnDescriptor descriptor)
{
    public PresenceField
    {
        requireNonNull(descriptor, "descriptor is null");
    }
}
