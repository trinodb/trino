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
package io.trino.hdfs.nativefs;

import com.google.common.collect.ImmutableMap;
import io.trino.filesystem.TrinoFileSystemFactory;

import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Native file system factories by scheme, exposed to Hadoop file systems.
 * <p>
 * Hadoop instantiates file systems reflectively from the {@code Configuration}, so
 * {@link TrinoFileSystemHadoopAdapter} cannot receive the factory through injection, and looks it up here.
 * <p>
 * The factories are held in a static field, so they are shared by everything loaded by the class loader
 * of this class. In server mode, each catalog loads the HDFS file system in its own class loader, so each
 * catalog has its own registry. When HDFS is on the plugin classpath, as in tests, catalogs share the
 * registry, and a factory registered later replaces an earlier one for the same scheme.
 */
public final class NativeFileSystemRegistry
{
    private static volatile Map<String, TrinoFileSystemFactory> factories = ImmutableMap.of();

    private NativeFileSystemRegistry() {}

    public static synchronized void register(Map<String, TrinoFileSystemFactory> nativeFactories)
    {
        factories = ImmutableMap.<String, TrinoFileSystemFactory>builder()
                .putAll(factories)
                .putAll(nativeFactories)
                .buildKeepingLast();
    }

    public static Set<String> schemes()
    {
        return factories.keySet();
    }

    public static Optional<TrinoFileSystemFactory> get(String scheme)
    {
        return Optional.ofNullable(factories.get(scheme));
    }
}
