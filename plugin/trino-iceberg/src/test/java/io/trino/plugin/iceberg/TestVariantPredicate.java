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
package io.trino.plugin.iceberg;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.json.JsonCodec;
import io.airlift.json.JsonCodecFactory;
import io.airlift.json.JsonMapperProvider;
import io.trino.block.BlockJsonSerde;
import io.trino.spi.block.Block;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.Type;
import io.trino.type.TypeDeserializer;
import org.junit.jupiter.api.Test;

import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.plugin.iceberg.ColumnIdentity.primitiveColumnIdentity;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestVariantPredicate
{
    private static final IcebergColumnHandle COLUMN = variantColumn(1, "v");

    @Test
    void testToColumnDomain()
    {
        VariantPredicate predicate = predicate(ValueSet.ofRanges(
                Range.lessThan(BIGINT, -128L),
                Range.equal(BIGINT, 5L),
                Range.greaterThan(BIGINT, 100L)));

        assertThat(predicate.toColumnDomain(BIGINT)).contains(predicate.domain());
        // The values that a TINYINT cannot hold are cut off
        assertThat(predicate.toColumnDomain(TINYINT)).contains(Domain.create(
                ValueSet.ofRanges(Range.equal(TINYINT, 5L), Range.range(TINYINT, 100L, false, 127L, true)),
                false));
        assertThat(predicate(ValueSet.of(BIGINT, 1000L)).toColumnDomain(TINYINT)).contains(Domain.none(TINYINT));

        assertThat(predicate.toColumnDomain(DOUBLE)).isEmpty();
        // The cast to the narrower type can fail
        assertThat(predicate(ValueSet.of(INTEGER, 5L)).toColumnDomain(BIGINT)).isEmpty();
        assertThat(predicate(ValueSet.of(DOUBLE, 5.0)).toColumnDomain(BIGINT)).isEmpty();
    }

    @Test
    void testIntersect()
    {
        VariantPredicate low = predicate(ValueSet.ofRanges(Range.greaterThan(BIGINT, 1L)));
        VariantPredicate high = predicate(ValueSet.ofRanges(Range.lessThan(BIGINT, 5L)));
        VariantPredicate otherCast = predicate(ValueSet.of(DOUBLE, 5.0));
        VariantPredicate otherField = new VariantPredicate(COLUMN, new VariantPath(ImmutableList.of("a", "b")), low.domain());
        VariantPredicate otherColumn = new VariantPredicate(variantColumn(2, "w"), low.path(), low.domain());

        assertThat(VariantPredicate.intersect(ImmutableList.of(low, otherCast, otherField, high, otherColumn)))
                .containsExactlyInAnyOrder(
                        predicate(ValueSet.ofRanges(Range.range(BIGINT, 1L, false, 5L, false))),
                        otherCast,
                        otherField,
                        otherColumn);
    }

    @Test
    void testInvalidPredicates()
    {
        Domain domain = Domain.singleValue(BIGINT, 5L);
        VariantPath path = new VariantPath(ImmutableList.of("a"));
        assertThatThrownBy(() -> new VariantPredicate(IcebergColumnHandle.optional(primitiveColumnIdentity(1, "x")).columnType(BIGINT).build(), path, domain))
                .hasMessage("column is not a top-level variant: 1:x:bigint");
        assertThatThrownBy(() -> new VariantPredicate(COLUMN.withVariantPaths(ImmutableSet.of(path)), path, domain))
                .hasMessage("column has variant paths");
        assertThatThrownBy(() -> new VariantPredicate(COLUMN, path, Domain.all(BIGINT)))
                .hasMessage("domain allows null");
    }

    @Test
    void testJsonRoundTrip()
    {
        JsonCodec<VariantPredicate> codec = new JsonCodecFactory(new JsonMapperProvider()
                .withJsonSerializers(ImmutableMap.of(Block.class, new BlockJsonSerde.Serializer(TESTING_BLOCK_ENCODING_SERDE)))
                .withJsonDeserializers(ImmutableMap.of(
                        Block.class, new BlockJsonSerde.Deserializer(TESTING_BLOCK_ENCODING_SERDE),
                        Type.class, new TypeDeserializer(TESTING_TYPE_MANAGER)))
                .get())
                .jsonCodec(VariantPredicate.class);
        VariantPredicate predicate = predicate(ValueSet.of(BIGINT, 5L));
        assertThat(codec.fromJson(codec.toJson(predicate))).isEqualTo(predicate);
        assertThat(predicate).hasToString("v['a']::bigint");
    }

    private static VariantPredicate predicate(ValueSet values)
    {
        return new VariantPredicate(COLUMN, new VariantPath(ImmutableList.of("a")), Domain.create(values, false));
    }

    private static IcebergColumnHandle variantColumn(int id, String name)
    {
        return IcebergColumnHandle.optional(primitiveColumnIdentity(id, name)).columnType(VARIANT).build();
    }
}
