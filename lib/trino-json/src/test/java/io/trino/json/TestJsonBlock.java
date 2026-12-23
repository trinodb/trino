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
package io.trino.json;

import io.airlift.slice.DynamicSliceOutput;
import io.airlift.slice.Slice;
import io.trino.spi.Page;
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Optional;
import java.util.stream.IntStream;

import static io.airlift.slice.Slices.utf8Slice;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestJsonBlock
{
    @Test
    void testLargeExpectedEntryCount()
    {
        for (int expectedEntries : new int[] {33_554_432, Integer.MAX_VALUE}) {
            JsonBlockBuilder builder = new JsonBlockBuilder(null, expectedEntries);
            assertThat(builder.getRetainedSizeInBytes()).isLessThan(1024);
            builder.appendJson(JsonItemBuilder.encodeBigint(42));
            builder.appendNull();
            JsonBlock block = builder.buildValueBlock();
            assertThat(block.getJson(0).materializeScalar().getLongValue()).isEqualTo(42);
            assertThat(block.isNull(1)).isTrue();
            assertThat(builder.getRetainedSizeInBytes()).isLessThan(1024 * 1024);
        }
    }

    @Test
    void testCopyAndAppendPositionsFromRegion()
    {
        JsonBlock source = mixedBlock().getRegion(63, 70);
        int[] positions = {69, 0, 1, 64, 0};
        assertPositions(source.copyPositions(positions, 0, positions.length), source, positions);

        JsonBlockBuilder builder = new JsonBlockBuilder(null, 1);
        builder.appendJson(JsonItemBuilder.encodeBigint(42));
        builder.appendPositions(source, new int[] {999, 69, 0, 1, 64, 0, 999}, 1, positions.length);
        assertPositions(builder.buildValueBlock().getRegion(1, positions.length), source, positions);
        assertThat(builder.buildValueBlock().getJson(0).materializeScalar().getLongValue()).isEqualTo(42);

        for (int count : new int[] {0, 1, 70}) {
            int[] range = IntStream.range(0, count).toArray();
            JsonBlockBuilder rangeBuilder = new JsonBlockBuilder(null, 1);
            rangeBuilder.appendRange(source, 0, count);
            assertPositions(rangeBuilder.buildValueBlock(), source, range);
            JsonBlockBuilder positionsBuilder = new JsonBlockBuilder(null, 1);
            positionsBuilder.appendPositions(source, range, 0, count);
            assertPositions(positionsBuilder.buildValueBlock(), source, range);
        }
    }

    @Test
    void testAppendRepeatedFromRegion()
    {
        JsonBlock source = mixedBlock().getRegion(63, 70);
        for (int position : new int[] {0, 1, 2}) {
            for (int count : new int[] {0, 1, 2, 65, 129}) {
                JsonBlockBuilder builder = new JsonBlockBuilder(null, 1);
                builder.appendRepeated(source, position, count);
                int[] positions = new int[count];
                Arrays.fill(positions, position);
                assertPositions(builder.buildValueBlock(), source, positions);
            }
        }
    }

    @Test
    void testCopyWithAppendedNullFromRegion()
    {
        JsonBlock source = mixedBlock().getRegion(63, 70);
        JsonBlock copy = source.copyWithAppendedNull();
        assertThat(copy.getPositionCount()).isEqualTo(71);
        assertThat(copy.isNull(70)).isTrue();
        assertPositions(copy.getRegion(0, 70), source, IntStream.range(0, 70).toArray());
        assertThat(copy.getValidityBitmap().orElseThrow().isSet(70)).isFalse();
    }

    @Test
    void testSerdeRegionsAndRawText()
    {
        JsonBlock source = mixedBlock();
        for (JsonBlock block : new JsonBlock[] {source.getRegion(63, 70), source.getRegion(1, 2), source.getRegion(0, 0)}) {
            JsonBlockEncoding encoding = new JsonBlockEncoding();
            DynamicSliceOutput output = new DynamicSliceOutput(64);
            encoding.writeBlock(null, output, block);
            JsonBlock restored = encoding.readBlock(null, output.slice().getInput());
            assertPositions(restored, block, IntStream.range(0, block.getPositionCount()).toArray());
            assertThat(restored.mayHaveNull()).isEqualTo(IntStream.range(0, block.getPositionCount()).anyMatch(block::isNull));
        }
        JsonBlockBuilder builder = new JsonBlockBuilder(null, 1);
        builder.appendJson(Json.unchecked(utf8Slice(" { \"b\": 1, \"a\": 2 } ")));
        JsonBlock block = builder.buildValueBlock();
        JsonBlockEncoding encoding = new JsonBlockEncoding();
        DynamicSliceOutput output = new DynamicSliceOutput(64);
        encoding.writeBlock(null, output, block);
        JsonBlock restored = encoding.readBlock(null, output.slice().getInput());
        assertThat(restored.mayHaveNull()).isFalse();
        assertThat(restored.getJson(0).isRawText()).isTrue();
        assertThat(restored.getJson(0).rawText()).isEqualTo(block.getJson(0).rawText());
    }

    private static JsonBlock mixedBlock()
    {
        JsonBlockBuilder builder = new JsonBlockBuilder(null, 1);
        for (int i = 0; i < 140; i++) {
            if (i % 3 == 0) {
                builder.appendNull();
            }
            else if (i % 2 == 0) {
                builder.appendJson(Json.unchecked(utf8Slice(" " + i + " ")));
            }
            else {
                builder.appendJson(JsonItemBuilder.encodeBigint(i));
            }
        }
        return builder.buildValueBlock();
    }

    private static void assertPositions(JsonBlock actual, JsonBlock source, int... positions)
    {
        assertThat(actual.getPositionCount()).isEqualTo(positions.length);
        for (int i = 0; i < positions.length; i++) {
            assertThat(actual.isNull(i)).isEqualTo(source.isNull(positions[i]));
            if (!actual.isNull(i)) {
                assertThat(actual.getRawSlice(i)).isEqualTo(source.getRawSlice(positions[i]));
            }
        }
    }

    @Test
    void testAppendAndRead()
    {
        JsonBlockBuilder builder = new JsonBlockBuilder(null, 4);
        Json a = JsonItems.parseToTree(utf8Slice("{\"k\": 1}"));
        Json b = JsonItems.parseToTree(utf8Slice("[1, 2, 3]"));
        Json c = JsonItemBuilder.JSON_NULL;
        builder.appendJson(a);
        builder.appendJson(b);
        builder.appendNull();
        builder.appendJson(c);

        Block block = builder.build();
        assertThat(block).isInstanceOf(JsonBlock.class);
        JsonBlock jsonBlock = (JsonBlock) block;
        assertThat(jsonBlock.getPositionCount()).isEqualTo(4);
        assertThat(jsonBlock.isNull(0)).isFalse();
        assertThat(jsonBlock.isNull(2)).isTrue();
        // The block hands back a view over its own buffer, equal to what was written.
        assertThat(jsonBlock.getJson(0)).isEqualTo(a);
        assertThat(jsonBlock.getJson(1)).isEqualTo(b);
        assertThat(jsonBlock.getJson(3)).isEqualTo(c);
    }

    @Test
    void testAllNullsBuildsRle()
    {
        JsonBlockBuilder builder = new JsonBlockBuilder(null, 4);
        builder.appendNull();
        builder.appendNull();
        builder.appendNull();
        Block block = builder.build();
        // An all-null block builds as a RunLengthEncodedBlock — same pattern as the
        // primitive array block builders.
        assertThat(block).isInstanceOf(RunLengthEncodedBlock.class);
        assertThat(block.getPositionCount()).isEqualTo(3);
        assertThat(block.isNull(0)).isTrue();
    }

    @Test
    void testCopyRegion()
    {
        JsonBlockBuilder builder = new JsonBlockBuilder(null, 4);
        Json a = JsonItems.parseToTree(utf8Slice("1"));
        Json b = JsonItems.parseToTree(utf8Slice("2"));
        Json c = JsonItems.parseToTree(utf8Slice("3"));
        Json d = JsonItems.parseToTree(utf8Slice("4"));
        builder.appendJson(a);
        builder.appendJson(b);
        builder.appendJson(c);
        builder.appendJson(d);

        JsonBlock region = ((JsonBlock) builder.build()).copyRegion(1, 2);
        assertThat(region.getPositionCount()).isEqualTo(2);
        assertThat(region.getJson(0)).isEqualTo(b);
        assertThat(region.getJson(1)).isEqualTo(c);
    }

    @Test
    void testCopyRegionReleasesUnusedPayload()
    {
        JsonBlock region = blockWithUnusedPayload().getRegion(1, 3);
        assertThat(region.getRetainedSizeInBytes()).isGreaterThan(1_000_000);

        JsonBlock copy = region.copyRegion(0, 3);
        assertThat(copy.getPositionCount()).isEqualTo(3);
        assertThat(copy.getJson(0)).isEqualTo(JsonItemBuilder.encodeBigint(7));
        assertThat(copy.getJson(1).isRawText()).isTrue();
        assertThat(copy.getJson(1).rawText()).isEqualTo(utf8Slice("7"));
        assertThat(copy.isNull(2)).isTrue();
        assertThat(copy.getRetainedSizeInBytes()).isLessThan(1024);
        assertThat(copy.copyRegion(0, 3)).isSameAs(copy);
    }

    @Test
    void testSingleValueBlockReleasesUnusedPayload()
    {
        JsonBlock region = blockWithUnusedPayload().getRegion(1, 3);
        for (int position = 0; position < region.getPositionCount(); position++) {
            JsonBlock copy = region.getSingleValueBlock(position);
            assertThat(copy.getPositionCount()).isEqualTo(1);
            assertThat(copy.isNull(0)).isEqualTo(region.isNull(position));
            if (!copy.isNull(0)) {
                assertThat(copy.getJson(0)).isEqualTo(region.getJson(position));
                assertThat(copy.getJson(0).isRawText()).isEqualTo(region.getJson(position).isRawText());
            }
            assertThat(copy.getRetainedSizeInBytes()).isLessThan(1024);
        }
    }

    @Test
    void testCopyRegionCompactsSliceView()
    {
        Slice payload = utf8Slice("x".repeat(1_000_000) + "7").slice(1_000_000, 1);
        JsonBlock block = new JsonBlock(1, Optional.empty(), new int[] {0, 1}, payload);

        JsonBlock copy = block.copyRegion(0, 1);
        assertThat(copy.getJson(0)).isEqualTo(JsonItemBuilder.encodeBigint(7));
        assertThat(copy.getRetainedSizeInBytes()).isLessThan(1024);
        assertThat(copy.copyRegion(0, 1)).isSameAs(copy);
    }

    @Test
    void testCopyEmptyAndNullRegions()
    {
        JsonBlock block = blockWithUnusedPayload();
        JsonBlock empty = block.copyRegion(3, 0);
        assertThat(empty.getPositionCount()).isZero();
        assertThat(empty.getRetainedSizeInBytes()).isLessThan(1024);
        assertThat(empty.copyRegion(0, 0)).isSameAs(empty);

        JsonBlock nullValue = block.copyRegion(3, 1);
        assertThat(nullValue.getPositionCount()).isEqualTo(1);
        assertThat(nullValue.isNull(0)).isTrue();
        assertThat(nullValue.getRetainedSizeInBytes()).isLessThan(1024);
    }

    @Test
    void testCopyRegionReusesCompactStorage()
    {
        JsonBlock block = new JsonBlock(2, Optional.of(new long[] {1}), new int[] {0, 1, 1}, utf8Slice("7"));
        assertThat(block.copyRegion(0, 2)).isSameAs(block);
    }

    @Test
    void testPageCompaction()
    {
        Page page = new Page(blockWithUnusedPayload().getRegion(1, 3));
        assertThat(page.getRetainedSizeInBytes()).isGreaterThan(1_000_000);

        page.compact();

        assertThat(page.getRetainedSizeInBytes()).isLessThan(1024);
        JsonBlock block = (JsonBlock) page.getBlock(0);
        assertThat(block.getJson(0)).isEqualTo(JsonItemBuilder.encodeBigint(7));
        assertThat(block.getJson(1)).isEqualTo(JsonItemBuilder.encodeBigint(7));
        assertThat(block.isNull(2)).isTrue();
        page.compact();
        assertThat(page.getBlock(0)).isSameAs(block);
    }

    private static JsonBlock blockWithUnusedPayload()
    {
        JsonBlockBuilder builder = new JsonBlockBuilder(null, 4);
        builder.appendJson(JsonItemBuilder.encodeVarchar(utf8Slice("x".repeat(1_000_000))));
        builder.appendJson(JsonItemBuilder.encodeBigint(7));
        builder.appendJson(Json.unchecked(utf8Slice("7")));
        builder.appendNull();
        return builder.buildValueBlock();
    }

    @Test
    void testSerdeRoundTrip()
    {
        JsonBlockBuilder builder = new JsonBlockBuilder(null, 3);
        Json a = JsonItems.parseToTree(utf8Slice("{\"k\": [1, 2, 3]}"));
        Json b = JsonItems.parseToTree(utf8Slice("\"hello\""));
        builder.appendJson(a);
        builder.appendNull();
        builder.appendJson(b);
        JsonBlock built = builder.buildValueBlock();

        JsonBlockEncoding encoding = new JsonBlockEncoding();
        DynamicSliceOutput out = new DynamicSliceOutput(64);
        encoding.writeBlock(null, out, built);

        JsonBlock read = encoding.readBlock(null, out.slice().getInput());
        assertThat(read.getPositionCount()).isEqualTo(3);
        assertThat(read.isNull(1)).isTrue();
        // The deserialized views preserve each payload.
        assertThat(read.getJson(0).encoding()).isEqualTo(a.encoding());
        assertThat(read.getJson(2).encoding()).isEqualTo(b.encoding());
    }

    @Test
    void testInvalidPositionThrows()
    {
        JsonBlockBuilder builder = new JsonBlockBuilder(null, 1);
        builder.appendJson(JsonItemBuilder.JSON_NULL);
        JsonBlock block = builder.buildValueBlock();
        assertThatThrownBy(() -> block.getJson(-1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Invalid position -1");
        assertThatThrownBy(() -> block.getJson(1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Invalid position 1");
    }

    @Test
    void testSizeAccountsForPayload()
    {
        // Operators size memory reservations and spill from these accessors, so a large payload
        // has to show up in them. A flat block stores bytes, so a tree value is encoded when it is
        // written — the cost the reference-holding block deferred — and the sizes are then O(1).
        JsonBlockBuilder builder = new JsonBlockBuilder(null, 1);
        JsonObject tree = (JsonObject) JsonItems.parseToTree(utf8Slice("{\"deep\": {\"deeper\": [1, 2, 3]}}"));
        builder.appendJson(tree);
        ValueBlock block = builder.buildValueBlock();

        long size = block.getSizeInBytes();
        long retained = block.getRetainedSizeInBytes();
        assertThat(size).isGreaterThan(0);
        assertThat(retained).isGreaterThan(size);

        // A big value must not report the same size as a small one.
        JsonBlockBuilder bigBuilder = new JsonBlockBuilder(null, 1);
        bigBuilder.appendJson(JsonItemBuilder.encodeVarchar(utf8Slice("x".repeat(100_000))));
        ValueBlock big = bigBuilder.buildValueBlock();

        JsonBlockBuilder smallBuilder = new JsonBlockBuilder(null, 1);
        smallBuilder.appendJson(JsonItemBuilder.encodeVarchar(utf8Slice("x")));
        ValueBlock small = smallBuilder.buildValueBlock();

        assertThat(big.getSizeInBytes()).isGreaterThan(100_000);
        assertThat(big.getSizeInBytes()).isGreaterThan(small.getSizeInBytes() * 100);
        assertThat(big.getRetainedSizeInBytes()).isGreaterThan(100_000);
    }

    @Test
    void testAppendAfterResetOverNull()
    {
        // Rewinding over a null and appending a value must not leave the position null. The
        // retained prefix keeps a null (position 0) so the block still carries a null array —
        // otherwise a stale marker at position 1 would be masked by dropping the array.
        JsonBlockBuilder builder = new JsonBlockBuilder(null, 4);
        Json value = JsonItems.parseToTree(utf8Slice("{\"k\": 1}"));

        builder.appendNull();
        builder.appendNull();
        builder.resetTo(1);
        builder.appendJson(value);

        JsonBlock block = builder.buildValueBlock();
        assertThat(block.getPositionCount()).isEqualTo(2);
        assertThat(block.isNull(0)).isTrue();
        assertThat(block.isNull(1)).isFalse();
        assertThat(block.getJson(1)).isEqualTo(value);

        // Rewinding away the only non-null value must leave an all-null prefix, which builds
        // as the all-null encoding (two positions, so the RLE isn't collapsed to its value).
        JsonBlockBuilder nulls = new JsonBlockBuilder(null, 4);
        nulls.appendNull();
        nulls.appendNull();
        nulls.appendJson(value);
        nulls.resetTo(2);
        assertThat(nulls.build()).isInstanceOf(RunLengthEncodedBlock.class);
    }

    @Test
    void testValidityBitmap()
    {
        JsonBlockBuilder builder = new JsonBlockBuilder(null, 4);
        Json a = JsonItems.parseToTree(utf8Slice("{\"k\": 1}"));
        Json b = JsonItems.parseToTree(utf8Slice("[1, 2, 3]"));
        builder.appendJson(a);
        builder.appendNull();
        builder.appendJson(b);
        builder.appendNull();
        JsonBlock block = builder.buildValueBlock();

        Bitmap bitmap = block.getValidityBitmap().orElseThrow();
        assertThat(bitmap.getBitCount()).isEqualTo(4);
        // Set bit means valid (non-null) — the inverse of valueIsNull.
        assertThat(bitmap.isSet(0)).isTrue();
        assertThat(bitmap.isSet(1)).isFalse();
        assertThat(bitmap.isSet(2)).isTrue();
        assertThat(bitmap.isSet(3)).isFalse();

        // A region-sliced block carries a non-zero arrayOffset: the bitmap must describe the
        // region, not the backing array. Positions 1..3 of the block above are null, b, null.
        JsonBlock region = (JsonBlock) block.getRegion(1, 3);
        Bitmap regionBitmap = region.getValidityBitmap().orElseThrow();
        assertThat(regionBitmap.getBitCount()).isEqualTo(3);
        assertThat(regionBitmap.isSet(0)).isFalse();
        assertThat(regionBitmap.isSet(1)).isTrue();
        assertThat(regionBitmap.isSet(2)).isFalse();

        // No nulls at all — nothing to describe.
        JsonBlockBuilder nonNull = new JsonBlockBuilder(null, 2);
        nonNull.appendJson(a);
        nonNull.appendJson(b);
        assertThat(nonNull.buildValueBlock().getValidityBitmap()).isEmpty();
    }
}
