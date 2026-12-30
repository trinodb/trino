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

import static com.google.common.base.MoreObjects.toStringHelper;
import static io.trino.spi.type.VariantType.VARIANT;
import static java.util.Objects.requireNonNull;

public class VariantField
        extends Field
{
    private final PrimitiveField metadata;
    private final VariantValueField value;

    public VariantField(int repetitionLevel, int definitionLevel, boolean required, PrimitiveField metadata, VariantValueField value)
    {
        super(VARIANT, repetitionLevel, definitionLevel, required);
        this.metadata = requireNonNull(metadata, "metadata is null");
        this.value = requireNonNull(value, "value is null");
    }

    public PrimitiveField getMetadata()
    {
        return metadata;
    }

    public VariantValueField getValue()
    {
        return value;
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("type", getType())
                .add("repetitionLevel", getRepetitionLevel())
                .add("definitionLevel", getDefinitionLevel())
                .add("required", isRequired())
                .add("metadata", metadata)
                .add("value", value)
                .toString();
    }
}
