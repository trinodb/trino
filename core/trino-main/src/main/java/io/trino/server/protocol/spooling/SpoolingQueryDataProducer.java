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
package io.trino.server.protocol.spooling;

import com.google.common.annotations.VisibleForTesting;
import io.airlift.slice.Slice;
import io.trino.client.QueryData;
import io.trino.client.spooling.DataAttributes;
import io.trino.client.spooling.EncodedQueryData;
import io.trino.server.ExternalUriInfo;
import io.trino.server.protocol.QueryDataProducer;
import io.trino.server.protocol.QueryResultRows;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import jakarta.ws.rs.core.UriBuilder;

import java.net.URI;
import java.util.function.Consumer;

import static io.trino.client.spooling.DataAttribute.ROWS_COUNT;
import static io.trino.client.spooling.DataAttribute.ROW_OFFSET;
import static io.trino.client.spooling.Segment.inlined;
import static io.trino.client.spooling.Segment.spooled;
import static io.trino.server.protocol.spooling.CoordinatorSegmentResource.spooledSegmentUriBuilder;
import static java.util.Objects.requireNonNull;

public class SpoolingQueryDataProducer
        implements QueryDataProducer
{
    @VisibleForTesting
    public static final int TARGET_SPOOLED_SEGMENTS_PER_RESPONSE = 64;

    private final String encoding;

    private long currentOffset;

    public SpoolingQueryDataProducer(String encoding)
    {
        this.encoding = requireNonNull(encoding, "encoding is null");
    }

    @Override
    public int targetSegmentsPerResponse()
    {
        return TARGET_SPOOLED_SEGMENTS_PER_RESPONSE;
    }

    @Override
    public int countSpooledSegments(Page page)
    {
        return SpooledMetadataBlockSerde.countSpooledSegments(page);
    }

    @Override
    public QueryData produce(ExternalUriInfo uriInfo, QueryResultRows rows, Consumer<TrinoException> throwableConsumer)
    {
        if (rows.isEmpty()) {
            return null;
        }
        EncodedQueryData.Builder builder = EncodedQueryData.builder(encoding);
        String downloadUriPrefix = null;
        String ackUriPrefix = null;
        for (Page page : rows.getPages()) {
            for (SpooledMetadataBlock metadataBlock : SpooledMetadataBlockSerde.deserialize(page)) {
                DataAttributes attributes = metadataBlock.attributes().toBuilder()
                        .set(ROW_OFFSET, currentOffset)
                        .build();
                switch (metadataBlock) {
                    case SpooledMetadataBlock.Spooled spooled -> {
                        if (downloadUriPrefix == null) {
                            UriBuilder uriBuilder = spooledSegmentUriBuilder(uriInfo);
                            String baseUri = uriBuilder.build().toString();
                            downloadUriPrefix = baseUri + "/download/";
                            ackUriPrefix = baseUri + "/ack/";
                        }
                        // SpoolingManagerBridge encodes identifiers as URL-safe Base64, so no URI escaping is needed
                        String identifier = spooled.identifier().toStringUtf8();
                        String downloadPrefix = downloadUriPrefix;
                        builder.withSegment(spooled(
                                spooled.directUri().orElseGet(() -> URI.create(downloadPrefix + identifier)),
                                URI.create(ackUriPrefix + identifier),
                                attributes,
                                spooled.headers()));
                    }
                    case SpooledMetadataBlock.Inlined inlined -> builder.withSegment(inlined(extractBytes(inlined.data()), attributes));
                }
                currentOffset += attributes.get(ROWS_COUNT, Long.class);
            }
        }
        return builder.build();
    }

    private static byte[] extractBytes(Slice data)
    {
        // May share the page's backing array; safe because the deserialized block owns a fresh array that nothing writes
        return data.isCompact() ? data.byteArray() : data.getBytes();
    }
}
