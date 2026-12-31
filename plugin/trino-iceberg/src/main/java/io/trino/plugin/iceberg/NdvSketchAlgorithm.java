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
package io.trino.plugin.iceberg;

import java.util.Optional;

import static java.util.Objects.requireNonNull;
import static org.apache.iceberg.puffin.StandardBlobTypes.APACHE_DATASKETCHES_THETA_V1;

public enum NdvSketchAlgorithm
{
    THETA(APACHE_DATASKETCHES_THETA_V1),
    // Compact DataSketches HLL bytes, proposed as apache-datasketches-hll-v1 in https://github.com/apache/iceberg/pull/18513
    // TODO Switch to the standard name once it lands
    HLL("trino-datasketches-hll-v1"),
    /**/;

    private final String blobType;

    NdvSketchAlgorithm(String blobType)
    {
        this.blobType = requireNonNull(blobType, "blobType is null");
    }

    public String blobType()
    {
        return blobType;
    }

    public static Optional<NdvSketchAlgorithm> fromBlobType(String blobType)
    {
        for (NdvSketchAlgorithm algorithm : values()) {
            if (algorithm.blobType.equals(blobType)) {
                return Optional.of(algorithm);
            }
        }
        return Optional.empty();
    }
}
