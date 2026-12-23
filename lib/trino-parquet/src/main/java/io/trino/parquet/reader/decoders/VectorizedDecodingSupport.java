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
package io.trino.parquet.reader.decoders;

import com.google.common.annotations.VisibleForTesting;
import com.sun.management.HotSpotDiagnosticMXBean;
import jdk.incubator.vector.VectorShape;

import java.lang.management.ManagementFactory;

public final class VectorizedDecodingSupport
{
    private static final boolean VECTORIZED_DECODING_SUPPORTED = isVectorizedDecodingSupported(VectorShape.preferredShape().vectorBitSize(), isSve2Enabled());

    private VectorizedDecodingSupport() {}

    public static boolean isVectorizedDecodingSupported()
    {
        return VECTORIZED_DECODING_SUPPORTED;
    }

    @VisibleForTesting
    static boolean isVectorizedDecodingSupported(int preferredBitWidth, boolean sve2Enabled)
    {
        // 256-bit vectors (x86, Graviton 3) use the 256-bit unpackers. 128-bit SVE 2 vectors use the 128-bit unpackers,
        // which beat scalar on Graviton 4 and 5. Other 128-bit hardware, such as Graviton 2, is not validated.
        return preferredBitWidth >= 256 || (preferredBitWidth == 128 && sve2Enabled);
    }

    private static boolean isSve2Enabled()
    {
        try {
            HotSpotDiagnosticMXBean diagnostics = ManagementFactory.getPlatformMXBean(HotSpotDiagnosticMXBean.class);
            return Integer.parseInt(diagnostics.getVMOption("UseSVE").getValue()) >= 2;
        }
        catch (RuntimeException e) {
            // UseSVE exists only in HotSpot on AArch64
            return false;
        }
    }
}
