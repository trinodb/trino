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
package io.trino.filesystem;

import java.io.IOException;
import java.time.Instant;
import java.util.Optional;

public interface TrinoInputFile
{
    TrinoInput newInput()
            throws IOException;

    TrinoInputStream newStream()
            throws IOException;

    /**
     * Exact length of the file, either observed from storage or predeclared when this
     * {@link TrinoInputFile} was created.
     */
    long length()
            throws IOException;

    Instant lastModified()
            throws IOException;

    boolean exists()
            throws IOException;

    Location location();

    /**
     * Reads the whole file, unless its content is still {@code knownVersion}, a version returned by an earlier
     * read of this location. The check is made by storage and never answered from a cache, so the result is as
     * current as that of a full read. File systems that cannot identify content by version always return the
     * data, without a version.
     *
     * @throws java.io.FileNotFoundException if the file does not exist
     */
    default VersionedContent readIfChanged(Optional<String> knownVersion)
            throws IOException
    {
        try (TrinoInputStream inputStream = newStream()) {
            return new VersionedContent(Optional.empty(), Optional.of(inputStream.readAllBytes()));
        }
    }
}
