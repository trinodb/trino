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
package io.trino.server;

import com.google.common.collect.ImmutableList;
import com.google.inject.Inject;
import io.airlift.jaxrs.netty.ByteBufferListEntity;
import io.airlift.slice.OutputStreamSliceOutput;
import io.airlift.slice.Slice;
import io.airlift.slice.SliceOutput;
import io.trino.FeaturesConfig;
import io.trino.FeaturesConfig.DataIntegrityVerification;

import java.io.EOFException;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.List;

import static com.google.common.base.Throwables.getCausalChain;
import static io.trino.execution.buffer.PagesSerdeUtil.NO_CHECKSUM;
import static io.trino.execution.buffer.PagesSerdeUtil.calculateChecksum;

public class PagesInputStreamFactory
{
    public static final int SERIALIZED_PAGES_MAGIC = 0xFEA4F001;

    private final boolean dataIntegrityVerificationEnabled;

    @Inject
    public PagesInputStreamFactory(FeaturesConfig featuresConfig)
    {
        this.dataIntegrityVerificationEnabled = featuresConfig.getExchangeDataIntegrityVerification() != DataIntegrityVerification.NONE;
    }

    public ByteBufferListEntity toByteBufferListEntity(List<Slice> serializedPages)
    {
        ByteBuffer header = ByteBuffer.allocate(Integer.BYTES + Long.BYTES + Integer.BYTES)
                .order(ByteOrder.LITTLE_ENDIAN)
                .putInt(SERIALIZED_PAGES_MAGIC)
                .putLong(dataIntegrityVerificationEnabled ? calculateChecksum(serializedPages) : NO_CHECKSUM)
                .putInt(serializedPages.size())
                .flip();
        ImmutableList.Builder<ByteBuffer> buffers = ImmutableList.builderWithExpectedSize(serializedPages.size() + 1);
        buffers.add(header);
        for (Slice page : serializedPages) {
            buffers.add(page.toByteBuffer());
        }
        return new ByteBufferListEntity(buffers.build());
    }

    public void write(OutputStream stream, List<Slice> serializedPages)
            throws IOException
    {
        try (stream) {
            SliceOutput header = new OutputStreamSliceOutput(stream);
            header.writeInt(SERIALIZED_PAGES_MAGIC);
            header.writeLong(dataIntegrityVerificationEnabled ? calculateChecksum(serializedPages) : NO_CHECKSUM);
            header.writeInt(serializedPages.size());
            header.flush();

            for (Slice page : serializedPages) {
                page.getInput().transferTo(stream);
            }
        }
        catch (IOException | UncheckedIOException e) {
            // EOF exception occurs when the client disconnects while writing data
            // This is not a "server" problem so we don't want to log this
            if (getCausalChain(e).stream().noneMatch(EOFException.class::isInstance)) {
                throw e;
            }
        }
    }
}
