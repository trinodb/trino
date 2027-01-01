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
import io.trino.client.columnar.ColumnarFormat;
import io.trino.server.protocol.arrow.ArrowEncoder;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.MediaType;

import java.util.Map;
import java.util.Optional;

import static io.trino.client.ResultStreamFormat.ACKNOWLEDGE_PARAMETER;
import static io.trino.client.ResultStreamFormat.COMPRESSION_PARAMETER;
import static io.trino.client.ResultStreamFormat.ENCODING_PARAMETER;
import static io.trino.client.ResultStreamFormat.RESULT_STREAM;
import static io.trino.client.ResultStreamFormat.VERSION;
import static io.trino.client.ResultStreamFormat.VERSION_PARAMETER;
import static java.util.Objects.requireNonNull;

/// What a client asks for when it accepts a result stream.
///
/// @param encoding the format of the rows
/// @param acknowledged whether the client tells which messages it has. The server keeps them until then.
public record ResultStreamOptions(Encoding encoding, Compression compression, boolean acknowledged)
{
    public ResultStreamOptions
    {
        requireNonNull(encoding, "encoding is null");
        requireNonNull(compression, "compression is null");
    }

    /// The options of a client that reads this version of the format, in an encoding the server has. Other clients get JSON.
    public static Optional<ResultStreamOptions> acceptedResultStream(HttpHeaders headers)
    {
        return headers.getAcceptableMediaTypes().stream()
                .filter(type -> RESULT_STREAM.equals(type.getType() + "/" + type.getSubtype()))
                .map(MediaType::getParameters)
                .filter(parameters -> VERSION.equals(parameters.get(VERSION_PARAMETER)))
                .flatMap(parameters -> parse(parameters).stream())
                .findFirst();
    }

    private static Optional<ResultStreamOptions> parse(Map<String, String> parameters)
    {
        Encoding encoding;
        switch (parameters.get(ENCODING_PARAMETER)) {
            case null -> encoding = Encoding.COLUMNAR;
            case ColumnarFormat.COLUMNAR -> encoding = Encoding.COLUMNAR;
            case ArrowEncoder.ARROW -> encoding = Encoding.ARROW;
            default -> {
                return Optional.empty();
            }
        }
        Compression compression = switch (parameters.get(COMPRESSION_PARAMETER)) {
            case "lz4" -> Compression.LZ4;
            case "zstd" -> Compression.ZSTD;
            case null, default -> Compression.NONE;
        };
        return Optional.of(new ResultStreamOptions(encoding, compression, "true".equals(parameters.get(ACKNOWLEDGE_PARAMETER))));
    }

    public enum Encoding
    {
        COLUMNAR,
        ARROW,
    }
}
