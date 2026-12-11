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
package io.trino.plugin.couchbase;

import com.google.common.collect.ImmutableList;
import io.airlift.json.JsonCodec;
import io.trino.spi.TrinoException;
import jakarta.inject.Inject;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.json.JsonCodec.jsonCodec;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;

/**
 * Reads table definitions from the files in {@code couchbase.schema-folder}.
 * The files are small, so they are read on every call and changes are picked up without a restart.
 */
public class CouchbaseSchemaProvider
{
    private static final String SUFFIX = ".json";
    private static final JsonCodec<CouchbaseTableSchema> CODEC = jsonCodec(CouchbaseTableSchema.class);

    private final Path folder;

    @Inject
    public CouchbaseSchemaProvider(CouchbaseConfig config)
    {
        this.folder = Path.of(requireNonNull(config, "config is null").getSchemaFolder());
    }

    /**
     * Returns the collection names, as spelled in the file names.
     */
    public List<String> listCollections()
    {
        if (!Files.isDirectory(folder)) {
            return ImmutableList.of();
        }
        try (Stream<Path> files = Files.list(folder)) {
            return files
                    .map(path -> path.getFileName().toString())
                    .filter(name -> name.endsWith(SUFFIX))
                    .map(name -> name.substring(0, name.length() - SUFFIX.length()))
                    .sorted()
                    .collect(toImmutableList());
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Trino lower-cases table names, so the match is case-insensitive.
     */
    public Optional<String> findCollection(String tableName)
    {
        return listCollections().stream()
                .filter(collection -> collection.toLowerCase(ENGLISH).equals(tableName))
                .findFirst();
    }

    public CouchbaseTableSchema getSchema(String collection)
    {
        Path file = folder.resolve(collection + SUFFIX);
        try {
            return CODEC.fromJson(Files.readAllBytes(file));
        }
        catch (IOException | RuntimeException e) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Failed to read table definition " + file, e);
        }
    }
}
