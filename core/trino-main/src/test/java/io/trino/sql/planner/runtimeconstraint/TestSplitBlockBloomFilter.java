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
package io.trino.sql.planner.runtimeconstraint;

import com.google.common.collect.ImmutableList;
import io.airlift.json.JsonCodec;
import io.airlift.slice.DynamicSliceOutput;
import io.airlift.slice.Slice;
import io.trino.operator.InterpretedHashGenerator;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.spi.Page;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.stream.LongStream;

import static io.airlift.json.JsonCodec.jsonCodec;
import static io.trino.block.BlockAssertions.createRandomLongsBlock;
import static io.trino.block.BlockAssertions.createRandomStringBlock;
import static io.trino.operator.InterpretedHashGenerator.createPagePrefixHashGenerator;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilter.BLOCK_BYTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestSplitBlockBloomFilter
{
    private static final NullSafeHashCompiler HASH_COMPILER = new NullSafeHashCompiler(new TypeOperators());

    @Test
    void testEveryInsertedKeyIsFound()
    {
        for (List<Type> keyTypes : ImmutableList.<List<Type>>of(ImmutableList.of(BIGINT), ImmutableList.of(BIGINT, VARCHAR))) {
            long[] hashes = rawHashes(keyTypes, 20_000);
            long[] inserted = Arrays.copyOf(hashes, 10_000);
            SplitBlockBloomFilter filter = build(65_536, inserted);
            assertThat(LongStream.of(inserted).allMatch(filter::mightContain)).isTrue();
            // at 10 or more bits per key, about one other key in a hundred is a false positive
            assertThat(Arrays.stream(hashes, 10_000, 20_000).filter(filter::mightContain).count()).isLessThan(500);
        }
    }

    @Test
    void testFoldedFilterEqualsNarrowerBuild()
    {
        long[] hashes = LongStream.range(0, 4000).toArray();
        // 4,000 keys at 10 bits per key size the slab to 8 kB; a 64 kB builder buffers only 2,048 hashes, so it allocates
        // the slab at capacity and the build folds it to 8 kB, which is the filter of a slab allocated at 8 kB, and of a
        // 1 MB builder, which buffers the keys and builds them at 8 kB directly
        SplitBlockBloomFilter wide = build(65_536, hashes);
        assertThat(wide).isEqualTo(build(8192, hashes));
        assertThat(wide).isEqualTo(build(1024 * 1024, hashes));
        SplitBlockBloomFilter narrow = build(4096, hashes);
        assertThat(wide.fold(4096)).isEqualTo(narrow);
        assertThat(wide.fold(8192)).isSameAs(wide);
    }

    @Test
    void testRoundTrip()
    {
        JsonCodec<SplitBlockBloomFilter> codec = jsonCodec(SplitBlockBloomFilter.class);
        SplitBlockBloomFilter filter = build(4096, LongStream.range(0, 1000).toArray());

        String json = codec.toJson(filter);
        assertThat(json).doesNotContain("retainedSizeInBytes");
        assertThat(codec.fromJson(json)).isEqualTo(filter);
        assertThat(filter.getEstimatedEncodedSizeInBytes()).isGreaterThanOrEqualTo(json.length());

        // the JSON slab is the base64 of the binary slab's little-endian longs
        DynamicSliceOutput output = new DynamicSliceOutput(filter.slabSizeInBytes());
        filter.writeSlab(output);
        Slice slab = output.slice();
        assertThat(json).contains("\"" + Base64.getEncoder().encodeToString(slab.getBytes()) + "\"");
        assertThat(SplitBlockBloomFilter.readSlab(filter.keyCount(), slab.length(), slab.getInput())).isEqualTo(filter);

        // a slab that is not a power of two of whole blocks, or is cut short, is rejected
        assertThatThrownBy(() -> SplitBlockBloomFilter.fromJson(0, new byte[12]))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("slab is not whole longs");
        assertThatThrownBy(() -> SplitBlockBloomFilter.fromJson(0, new byte[3 * BLOCK_BYTES]))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("slab must be a power-of-two number of blocks");
        assertThatThrownBy(() -> SplitBlockBloomFilter.readSlab(filter.keyCount(), -Long.BYTES, slab.getInput()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("invalid slab size: -8");
        assertThatThrownBy(() -> SplitBlockBloomFilter.readSlab(filter.keyCount(), slab.length(), slab.slice(0, slab.length() - Long.BYTES).getInput()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("slab of %s bytes is truncated", slab.length());
    }

    private static SplitBlockBloomFilter build(int slabCapacityBytes, long[] rawHashes)
    {
        SplitBlockBloomFilterBuilder builder = new SplitBlockBloomFilterBuilder(slabCapacityBytes);
        builder.insert(rawHashes, rawHashes.length);
        return builder.build().orElseThrow();
    }

    private static long[] rawHashes(List<Type> keyTypes, int rows)
    {
        Page page = new Page(createRandomLongsBlock(rows, 0.0f));
        if (keyTypes.size() > 1) {
            page = page.appendColumn(createRandomStringBlock(rows, 0.0f, 16));
        }
        InterpretedHashGenerator generator = createPagePrefixHashGenerator(keyTypes, HASH_COMPILER);
        long[] hashes = new long[rows];
        generator.hash(page, 0, rows, hashes);
        return hashes;
    }
}
