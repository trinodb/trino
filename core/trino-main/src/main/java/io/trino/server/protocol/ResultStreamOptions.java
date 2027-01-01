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
package io.trino.server.protocol;

import io.trino.client.ResultStreamFormat.Compression;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.MediaType;

import java.util.Map;
import java.util.Optional;

import static io.trino.client.ResultStreamFormat.ACKNOWLEDGE_PARAMETER;
import static io.trino.client.ResultStreamFormat.COMPRESSION_PARAMETER;
import static io.trino.client.ResultStreamFormat.RESULT_STREAM;
import static io.trino.client.ResultStreamFormat.VERSION;
import static io.trino.client.ResultStreamFormat.VERSION_PARAMETER;
import static java.util.Objects.requireNonNull;

/// What a client asks for when it accepts a result stream.
///
/// @param acknowledged whether the client tells which messages it has. The server keeps them until then.
public record ResultStreamOptions(Compression compression, boolean acknowledged)
{
    public ResultStreamOptions
    {
        requireNonNull(compression, "compression is null");
    }

    /// The options of a client that reads this version of the format. Other clients get JSON.
    public static Optional<ResultStreamOptions> acceptedResultStream(HttpHeaders headers)
    {
        return headers.getAcceptableMediaTypes().stream()
                .filter(type -> RESULT_STREAM.equals(type.getType() + "/" + type.getSubtype()))
                .map(MediaType::getParameters)
                .filter(parameters -> VERSION.equals(parameters.get(VERSION_PARAMETER)))
                .map(ResultStreamOptions::parse)
                .findFirst();
    }

    private static ResultStreamOptions parse(Map<String, String> parameters)
    {
        Compression compression = switch (parameters.get(COMPRESSION_PARAMETER)) {
            case "lz4" -> Compression.LZ4;
            case "zstd" -> Compression.ZSTD;
            case null, default -> Compression.NONE;
        };
        return new ResultStreamOptions(compression, "true".equals(parameters.get(ACKNOWLEDGE_PARAMETER)));
    }
}
