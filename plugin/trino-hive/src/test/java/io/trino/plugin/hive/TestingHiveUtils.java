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
package io.trino.plugin.hive;

import com.google.common.collect.ImmutableList;
import com.google.inject.Injector;
import com.google.inject.Key;
import io.trino.filesystem.FileIterator;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.testing.PlanTester;
import io.trino.testing.QueryRunner;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.List;

import static io.trino.plugin.hive.HiveQueryRunner.HIVE_CATALOG;
import static java.nio.charset.StandardCharsets.UTF_8;

public final class TestingHiveUtils
{
    private TestingHiveUtils() {}

    public static <T> T getConnectorService(PlanTester planTester, Class<T> clazz)
    {
        return ((HiveConnector) planTester.getConnector(HIVE_CATALOG)).getInjector().getInstance(clazz);
    }

    public static <T> T getConnectorService(QueryRunner queryRunner, Class<T> clazz)
    {
        return getConnectorInjector(queryRunner).getInstance(clazz);
    }

    public static <T> T getConnectorService(QueryRunner queryRunner, Key<T> key)
    {
        return getConnectorInjector(queryRunner).getInstance(key);
    }

    public static TrinoFileSystem getTrinoFileSystem(QueryRunner queryRunner)
    {
        return getConnectorService(queryRunner, TrinoFileSystemFactory.class)
                .create(ConnectorIdentity.ofUser("test"));
    }

    public static List<Location> listVisibleFiles(TrinoFileSystem fileSystem, Location directory)
            throws IOException
    {
        ImmutableList.Builder<Location> visibleFiles = ImmutableList.builder();
        FileIterator files = fileSystem.listFiles(directory);
        while (files.hasNext()) {
            Location candidate = files.next().location();
            if (candidate.parentDirectory().equals(directory) && !candidate.fileName().startsWith(".") && !candidate.fileName().startsWith("_")) {
                visibleFiles.add(candidate);
            }
        }
        return visibleFiles.build();
    }

    public static byte[] readFirstVisibleFile(TrinoFileSystem fileSystem, Location directory)
            throws IOException
    {
        List<Location> files = listVisibleFiles(fileSystem, directory);
        if (files.isEmpty()) {
            throw new AssertionError("No data file found in " + directory);
        }
        try (InputStream in = fileSystem.newInputFile(files.getFirst()).newStream()) {
            return in.readAllBytes();
        }
    }

    public static void writeFile(TrinoFileSystem fileSystem, Location file, byte[] content)
            throws IOException
    {
        fileSystem.createDirectory(file.parentDirectory());
        try (OutputStream out = fileSystem.newOutputFile(file).create()) {
            out.write(content);
        }
    }

    public static void writeFile(TrinoFileSystem fileSystem, Location file, String content)
            throws IOException
    {
        writeFile(fileSystem, file, content.getBytes(UTF_8));
    }

    private static Injector getConnectorInjector(QueryRunner queryRunner)
    {
        return ((HiveConnector) queryRunner.getCoordinator().getConnector(HIVE_CATALOG)).getInjector();
    }
}
