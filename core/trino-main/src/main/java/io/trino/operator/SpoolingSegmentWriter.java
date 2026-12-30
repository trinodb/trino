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
package io.trino.operator;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.trino.client.spooling.DataAttributes;
import io.trino.operator.OperationTimer.OperationTiming;
import io.trino.server.protocol.spooling.SpooledMetadataBlock;
import io.trino.spi.QueryId;
import io.trino.spi.spool.SpooledLocation;
import io.trino.spi.spool.SpooledSegmentHandle;
import io.trino.spi.spool.SpoolingContext;
import io.trino.spi.spool.SpoolingManager;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.function.BooleanSupplier;

import static io.trino.client.spooling.DataAttribute.EXPIRES_AT;
import static java.util.Objects.requireNonNull;

final class SpoolingSegmentWriter
{
    private final SpoolingManager spoolingManager;
    private final QueryId queryId;
    private final ZoneId clientZoneId;
    private final String encoding;
    private final OperationTiming spoolingTiming;

    SpoolingSegmentWriter(
            SpoolingManager spoolingManager,
            QueryId queryId,
            ZoneId clientZoneId,
            String encoding,
            OperationTiming spoolingTiming)
    {
        this.spoolingManager = requireNonNull(spoolingManager, "spoolingManager is null");
        this.queryId = requireNonNull(queryId, "queryId is null");
        this.clientZoneId = requireNonNull(clientZoneId, "clientZoneId is null");
        this.encoding = requireNonNull(encoding, "encoding is null");
        this.spoolingTiming = requireNonNull(spoolingTiming, "spoolingTiming is null");
    }

    // Uploads pre-encoded segment bytes and returns the metadata block.
    // Recoverable IOExceptions are returned rather than thrown so the caller can fall back to inlining on the driver thread.
    SegmentWriteResult write(Slice encodedData, DataAttributes encodedAttributes, long rows, long rawSize, BooleanSupplier isClosed)
    {
        if (isClosed.getAsBoolean()) {
            return new SegmentWriteResult.Cancelled();
        }

        SpooledSegmentHandle segmentHandle = spoolingManager.create(new SpoolingContext(encoding, queryId, rows, rawSize));
        OperationTimer overallTimer = new OperationTimer(false);
        try {
            try (OutputStream output = spoolingManager.createOutputStream(segmentHandle)) {
                if (isClosed.getAsBoolean()) {
                    return new SegmentWriteResult.Cancelled();
                }
                output.write(encodedData.byteArray(), encodedData.byteArrayOffset(), encodedData.length());
            }
            finally {
                overallTimer.end(spoolingTiming);
            }

            if (isClosed.getAsBoolean()) {
                return new SegmentWriteResult.Cancelled();
            }

            DataAttributes attributes = encodedAttributes.toBuilder()
                    .set(EXPIRES_AT, ZonedDateTime.ofInstant(segmentHandle.expirationTime(), clientZoneId).toLocalDateTime().toString())
                    .build();
            SpooledLocation location = spoolingManager.location(segmentHandle);
            return new SegmentWriteResult.Spooled(SpooledMetadataBlock.forSpooledLocation(location, attributes));
        }
        catch (IOException e) {
            if (isClosed.getAsBoolean()) {
                return new SegmentWriteResult.Cancelled();
            }
            if (!spoolingManager.isRecoverableException(e)) {
                throw new UncheckedIOException(e);
            }
            return new SegmentWriteResult.RecoverableFailure(e);
        }
    }

    sealed interface SegmentWriteResult
            permits SegmentWriteResult.Cancelled,
                    SegmentWriteResult.Inlined,
                    SegmentWriteResult.RecoverableFailure,
                    SegmentWriteResult.Spooled
    {
        record Cancelled()
                implements SegmentWriteResult {}

        record Spooled(SpooledMetadataBlock block)
                implements SegmentWriteResult
        {
            public Spooled
            {
                requireNonNull(block, "block is null");
            }
        }

        record Inlined(List<SpooledMetadataBlock> blocks)
                implements SegmentWriteResult
        {
            public Inlined
            {
                blocks = ImmutableList.copyOf(requireNonNull(blocks, "blocks is null"));
            }
        }

        record RecoverableFailure(IOException cause)
                implements SegmentWriteResult
        {
            public RecoverableFailure
            {
                requireNonNull(cause, "cause is null");
            }
        }
    }
}
