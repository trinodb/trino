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
package io.trino.execution.buffer;

import io.airlift.slice.Slice;

import static io.trino.execution.buffer.ExchangeStreamFrames.BODY_LENGTH_OFFSET;
import static io.trino.execution.buffer.ExchangeStreamFrames.PAGE_BATCH;
import static io.trino.execution.buffer.ExchangeStreamFrames.TYPE_OFFSET;

/**
 * The layout of exchange stream frames, for tests that inject faults into the frames a producer writes.
 */
public final class TestingExchangeStreamFrames
{
    public static final int FRAME_HEADER_SIZE = ExchangeStreamFrames.FRAME_HEADER_SIZE;
    // the checksum of a page batch follows its page count
    public static final int PAGE_BATCH_CHECKSUM_OFFSET = FRAME_HEADER_SIZE + Integer.BYTES;

    private TestingExchangeStreamFrames() {}

    /**
     * The size of the frame, including the header it starts with.
     */
    public static long frameBytes(Slice header)
    {
        return FRAME_HEADER_SIZE + (long) header.getInt(BODY_LENGTH_OFFSET);
    }

    public static boolean isPageBatch(Slice header)
    {
        return header.getByte(TYPE_OFFSET) == PAGE_BATCH;
    }
}
