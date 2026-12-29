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

import com.google.common.collect.ImmutableList;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;

import java.util.List;
import java.util.Optional;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.toList;

public class GroupField
        extends Field
{
    private final List<Optional<Field>> children;
    private final Optional<PresenceField> presenceField;

    public GroupField(Type type, int repetitionLevel, int definitionLevel, boolean required, List<Optional<Field>> children)
    {
        this(type, repetitionLevel, definitionLevel, required, children, Optional.empty());
    }

    public GroupField(
            Type type,
            int repetitionLevel,
            int definitionLevel,
            boolean required,
            List<Optional<Field>> children,
            Optional<PresenceField> presenceField)
    {
        super(type, repetitionLevel, definitionLevel, required);

        switch (type) {
            case RowType rowType -> checkArgument(rowType.getFields().size() == children.size(), "Expected %s children for RowType, but got %s", rowType.getFields().size(), children.size());
            case MapType _ -> checkArgument(children.size() == 2, "Expected 2 children for MapType, but got %s", children.size());
            case ArrayType _ -> checkArgument(children.size() == 1, "Expected 1 child for ArrayType, but got %s", children.size());
            default -> throw new IllegalArgumentException("Unsupported type for group field: " + type);
        }

        this.children = ImmutableList.copyOf(requireNonNull(children, "children is null"));
        this.presenceField = requireNonNull(presenceField, "presenceField is null");
        checkArgument(presenceField.isEmpty() || type instanceof RowType, "presenceField is only supported for RowType");
        checkArgument(presenceField.isEmpty() || this.children.stream().allMatch(Optional::isEmpty), "presenceField is only valid when all children are absent");
    }

    public List<Optional<Field>> getChildren()
    {
        return children;
    }

    public Optional<PresenceField> getPresenceField()
    {
        return presenceField;
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("type", getType())
                .add("repetitionLevel", getRepetitionLevel())
                .add("definitionLevel", getDefinitionLevel())
                .add("required", isRequired())
                .add("children", getChildren().stream()
                        .map(field -> field.orElse(null))
                        .collect(toList()))
                .add("presenceField", presenceField.orElse(null))
                .toString();
    }
}
