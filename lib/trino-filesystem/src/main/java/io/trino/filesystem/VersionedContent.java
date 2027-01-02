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

import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * The result of {@link TrinoInputFile#readIfChanged}.
 *
 * @param version identifies the content, or empty when the file system cannot identify it
 * @param data the whole content, or empty when it is still the version the caller already has
 */
public record VersionedContent(Optional<String> version, Optional<byte[]> data)
{
    public VersionedContent
    {
        requireNonNull(version, "version is null");
        requireNonNull(data, "data is null");
        checkArgument(version.isPresent() || data.isPresent(), "unchanged content must have a version");
    }
}
