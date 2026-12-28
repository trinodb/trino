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

import com.google.inject.Inject;
import io.airlift.slice.Slice;
import io.trino.FeaturesConfig;
import io.trino.FeaturesConfig.DataIntegrityVerification;

import java.io.EOFException;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.List;

import static com.google.common.base.Throwables.getCausalChain;
import static io.trino.execution.buffer.PagesSerdeUtil.NO_CHECKSUM;
import static io.trino.execution.buffer.PagesSerdeUtil.calculateChecksum;
import static java.nio.ByteOrder.LITTLE_ENDIAN;

public class PagesInputStreamFactory
{
    public static final int SERIALIZED_PAGES_MAGIC = 0xFEA4F001;

    private static final int CHECKSUM_OFFSET = Integer.BYTES;
    private static final int PAGES_COUNT_OFFSET = CHECKSUM_OFFSET + Long.BYTES;
    private static final int RESPONSE_HEADER_SIZE = PAGES_COUNT_OFFSET + Integer.BYTES;

    private static final VarHandle INT_HANDLE = MethodHandles.byteArrayViewVarHandle(int[].class, LITTLE_ENDIAN);
    private static final VarHandle LONG_HANDLE = MethodHandles.byteArrayViewVarHandle(long[].class, LITTLE_ENDIAN);

    private final boolean dataIntegrityVerificationEnabled;

    @Inject
    public PagesInputStreamFactory(FeaturesConfig featuresConfig)
    {
        this.dataIntegrityVerificationEnabled = featuresConfig.getExchangeDataIntegrityVerification() != DataIntegrityVerification.NONE;
    }

    public void write(OutputStream stream, List<Slice> serializedPages)
            throws IOException
    {
        try (stream) {
            byte[] header = new byte[RESPONSE_HEADER_SIZE];
            INT_HANDLE.set(header, 0, SERIALIZED_PAGES_MAGIC);
            LONG_HANDLE.set(header, CHECKSUM_OFFSET, dataIntegrityVerificationEnabled ? calculateChecksum(serializedPages) : NO_CHECKSUM);
            INT_HANDLE.set(header, PAGES_COUNT_OFFSET, serializedPages.size());
            stream.write(header);

            for (Slice page : serializedPages) {
                if (page.length() > 0) {
                    page.getBytes(0, stream, page.length());
                }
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
