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
import io.trino.spi.type.RowType;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.schema.PrimitiveType;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

import static io.trino.spi.type.IntegerType.INTEGER;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.apache.parquet.schema.Type.Repetition.OPTIONAL;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestGroupField
{
    @Test
    void testRejectsPresenceFieldWithPresentChild()
    {
        RowType rowType = RowType.from(List.of(RowType.field("a", INTEGER)));
        ColumnDescriptor descriptor = new ColumnDescriptor(new String[] {"root", "old"}, new PrimitiveType(OPTIONAL, INT32, "old"), 0, 2);
        PrimitiveField child = new PrimitiveField(INTEGER, false, descriptor, 1);
        PresenceField presenceField = new PresenceField(2, descriptor);

        assertThatThrownBy(() -> new GroupField(rowType, 0, 1, false, ImmutableList.of(Optional.of(child)), Optional.of(presenceField)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("presenceField is only valid when all children are absent");
    }

    @Test
    void testRejectsPresenceFieldOnNonRowType()
    {
        ArrayType arrayType = new ArrayType(INTEGER);
        ColumnDescriptor descriptor = new ColumnDescriptor(new String[] {"items", "list", "element"}, new PrimitiveType(OPTIONAL, INT32, "element"), 1, 3);
        PresenceField presenceField = new PresenceField(1, descriptor);

        assertThatThrownBy(() -> new GroupField(arrayType, 0, 1, false, ImmutableList.of(Optional.empty()), Optional.of(presenceField)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("presenceField is only supported for RowType");
    }
}
