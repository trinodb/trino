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
package io.trino.execution.v2.spill;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.DynamicSliceOutput;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.execution.buffer.PagesSerdeFactory;
import io.trino.spi.Page;
import io.trino.spi.type.Type;
import org.junit.jupiter.api.Test;

import javax.crypto.Cipher;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static io.trino.block.BlockAssertions.createRandomBlockForType;
import static io.trino.execution.buffer.CompressionCodec.LZ4;
import static io.trino.execution.buffer.PagesSerdes.createSpillingPagesSerdeFactory;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.operator.PageAssertions.assertPagesEqual;
import static io.trino.spi.StandardErrorCode.CORRUPT_PAGE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.util.Ciphers.createRandomAesEncryptionKey;
import static java.lang.Math.toIntExact;
import static java.nio.charset.StandardCharsets.UTF_8;
import static javax.crypto.Cipher.ENCRYPT_MODE;
import static org.assertj.core.api.Assertions.assertThat;

final class TestSpillFrameCodec
{
    private static final PagesSerdeFactory SERDE_FACTORY = createSpillingPagesSerdeFactory(TESTING_BLOCK_ENCODING_SERDE, LZ4);
    private static final List<Type> TYPES = ImmutableList.of(BIGINT, VARCHAR);

    private final SecretKey key = createRandomAesEncryptionKey();
    private final SpillFrameCodec codec = new SpillFrameCodec("test_run", key);
    private final List<Page> pages = ImmutableList.of(page(50), page(30_000), page(50));
    private final int maxFrameBytes = frames(codec).stream().mapToInt(Slice::length).max().orElseThrow();

    @Test
    void testReadsFromAnyFrame()
    {
        DynamicSliceOutput run = new DynamicSliceOutput(0);
        List<Long> offsets = new ArrayList<>();
        for (Slice frame : frames(codec)) {
            offsets.add((long) run.size());
            run.writeBytes(frame);
        }
        for (int start = 0; start < pages.size(); start++) {
            long offset = offsets.get(start);
            Slice range = run.slice().slice(toIntExact(offset), toIntExact(run.size() - offset));
            assertPagesEqual(TYPES, read(codec, offset, run.size(), range), pages.subList(start, pages.size()));
        }
    }

    @Test
    void testFrameFormat()
            throws Exception
    {
        List<Slice> frames = frames(codec);
        long offset = frames.getFirst().length();
        Slice frame = frames.get(1);
        // large enough for the cipher to encrypt most of it in bulk
        assertThat(frame.length()).isGreaterThan(1024 * 1024);

        Slice serializedPage = SERDE_FACTORY.createSerializer(Optional.empty()).serialize(pages.get(1));
        Slice header = Slices.allocate(20);
        header.setInt(0, 0x53_50_46_01);
        header.setInt(4, serializedPage.length());
        byte[] nonce = frame.getBytes(8, 12);
        header.setBytes(8, nonce);

        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(ENCRYPT_MODE, key, new GCMParameterSpec(128, nonce));
        DynamicSliceOutput additionalData = new DynamicSliceOutput(0);
        additionalData.writeBytes("test_run".getBytes(UTF_8));
        additionalData.writeLong(offset);
        additionalData.writeBytes(header);
        cipher.updateAAD(additionalData.slice().getBytes());
        DynamicSliceOutput expected = new DynamicSliceOutput(0);
        expected.writeBytes(header);
        expected.writeBytes(cipher.doFinal(serializedPage.getBytes()));

        assertThat(frame).isEqualTo(expected.slice());
        // A nonce must not repeat under the run's key.
        assertThat(frame.getLong(12)).isEqualTo(offset);
    }

    @Test
    void testFramesPagesInUse()
    {
        // The page is a part of an array that others still read.
        Slice serializedPage = SERDE_FACTORY.createSerializer(Optional.empty()).serialize(pages.getFirst());
        Slice shared = Slices.allocate(serializedPage.length() + 200);
        shared.setBytes(100, serializedPage);
        Slice before = shared.copy();

        Slice frame = codec.createFramer().frame(shared.slice(100, serializedPage.length()), 5000);
        assertThat(shared).isEqualTo(before);
        assertThat(codec.readSerializedPages(frame.getBytes(), 5000, frame.length())).containsExactly(serializedPage);
    }

    @Test
    void testDetectsAnyFlippedByte()
    {
        Slice frame = frames(codec).getFirst();
        for (int position = 0; position < frame.length(); position++) {
            Slice altered = frame.copy();
            altered.setByte(position, altered.getByte(position) ^ 0x80);
            assertCorrupt(0, frame.length(), altered);
        }
    }

    @Test
    void testDetectsFrameFromElsewhere()
    {
        List<Slice> frames = frames(codec);
        // The same frame reads at its own offset, so only the move makes it corrupt.
        Slice moved = frames.get(1);
        long ownOffset = frames.getFirst().length();
        assertPagesEqual(TYPES, read(codec, ownOffset, ownOffset + moved.length(), moved), pages.subList(1, 2));
        assertCorrupt(0, moved.length(), moved);

        // Even a run that shared the key could not lend its frames.
        Slice otherRun = frames(new SpillFrameCodec("other_run", key)).getFirst();
        assertCorrupt(0, otherRun.length(), otherRun);
    }

    @Test
    void testDetectsTruncatedFrame()
    {
        Slice frame = frames(codec).getFirst();
        for (int length = 1; length < frame.length(); length++) {
            Slice truncated = frame.slice(0, length);
            // the range stops short
            assertCorrupt(0, length, truncated);
            // the data stops short of the range
            assertCorrupt(0, frame.length(), truncated);
        }
    }

    @Test
    void testRejectsOversizedLengthBeforeReadingFrame()
    {
        Slice header = frames(codec).getFirst().copy(0, 20);
        // The length follows the magic and version.
        header.setInt(4, 1024 * 1024 * 1024);
        // The input ends after the header, so a reader that went on to the frame would report that the data ends inside it.
        assertTrinoExceptionThrownBy(() -> read(codec, 0, 2L * 1024 * 1024 * 1024, header))
                .hasErrorCode(CORRUPT_PAGE)
                .hasMessage("Corrupt spill data in run test_run at offset 0: the frame is longer than any in the run");
    }

    private void assertCorrupt(long startOffset, long endOffset, Slice bytes)
    {
        assertTrinoExceptionThrownBy(() -> read(codec, startOffset, endOffset, bytes))
                .hasErrorCode(CORRUPT_PAGE)
                .hasMessageStartingWith("Corrupt spill data in run test_run at offset " + startOffset);
        assertTrinoExceptionThrownBy(() -> codec.readSerializedPages(bytes.getBytes(), startOffset, maxFrameBytes))
                .hasErrorCode(CORRUPT_PAGE)
                .hasMessageStartingWith("Corrupt spill data in run test_run at offset " + startOffset);
    }

    private List<Slice> frames(SpillFrameCodec codec)
    {
        SpillPageFramer framer = codec.createPageFramer(SERDE_FACTORY.createSerializer(Optional.empty()));
        ImmutableList.Builder<Slice> frames = ImmutableList.builder();
        long offset = 0;
        for (Page page : pages) {
            DynamicSliceOutput parts = new DynamicSliceOutput(0);
            framer.frame(page, offset).forEach(parts::writeBytes);
            Slice frame = parts.slice();
            frames.add(frame);
            offset += frame.length();
        }
        return frames.build();
    }

    private List<Page> read(SpillFrameCodec codec, long startOffset, long endOffset, Slice bytes)
    {
        return ImmutableList.copyOf(codec.readPages(bytes.getInput(), startOffset, endOffset, maxFrameBytes, SERDE_FACTORY.createDeserializer(Optional.empty())));
    }

    private static Page page(int positions)
    {
        return new Page(createRandomBlockForType(BIGINT, positions, 0.2f), createRandomBlockForType(VARCHAR, positions, 0.2f));
    }
}
