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
package io.trino.simd;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.trino.FeaturesConfig;

/**
 * The SIMD support used by block encodings, which the exchange configuration can turn off.
 */
@Singleton
public final class BlockEncodingSimdSupport
{
    private final SimdSupport simdSupport;

    @Inject
    public BlockEncodingSimdSupport(FeaturesConfig featuresConfig)
    {
        this(featuresConfig.isExchangeVectorizedSerdeEnabled());
    }

    public BlockEncodingSimdSupport(boolean enableAutoDetectedSimdSupport)
    {
        if (enableAutoDetectedSimdSupport) {
            simdSupport = SimdSupport.AUTO_DETECTED;
        }
        else {
            simdSupport = SimdSupport.NONE;
        }
    }

    public SimdSupport getSimdSupport()
    {
        return simdSupport;
    }
}
