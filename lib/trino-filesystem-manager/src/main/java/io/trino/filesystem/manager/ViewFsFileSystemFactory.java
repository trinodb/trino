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
package io.trino.filesystem.manager;

import com.google.common.collect.ImmutableMap;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.switching.SwitchingFileSystemFactory;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.security.ConnectorIdentity;

import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;

import static java.util.Objects.requireNonNull;

/// Accesses locations in Hadoop ViewFS mount links using the native file system
/// for the link target, such as S3, and delegates all other locations to the
/// fallback Hadoop file system.
final class ViewFsFileSystemFactory
        implements TrinoFileSystemFactory
{
    private final Function<Location, Optional<Entry<Location, Location>>> mountTable;
    private final Map<String, TrinoFileSystemFactory> factories;
    private final TrinoFileSystemFactory delegate;
    private final TrinoFileSystemFactory fallback;

    /// @param mountTable resolves a location in a mount link to `(mountRoot, target)`
    /// @param factories native file system factories by scheme
    /// @param fallback fallback file system factory for locations not in a native mount link
    public ViewFsFileSystemFactory(
            Function<Location, Optional<Entry<Location, Location>>> mountTable,
            Map<String, TrinoFileSystemFactory> factories,
            TrinoFileSystemFactory fallback)
    {
        this.mountTable = requireNonNull(mountTable, "mountTable is null");
        this.factories = ImmutableMap.copyOf(requireNonNull(factories, "factories is null"));
        this.delegate = new SwitchingFileSystemFactory(location -> this.factories.get(location.scheme().orElseThrow()));
        this.fallback = requireNonNull(fallback, "fallback is null");
    }

    /// Returns the mount root and target location if the location is in a mount link to a native file system.
    public Optional<ResolvedLocation> resolve(Location location)
    {
        return mountTable.apply(location)
                .filter(entry -> entry.getValue().scheme().filter(factories::containsKey).isPresent())
                .map(entry -> new ResolvedLocation(entry.getKey(), entry.getValue()));
    }

    @Override
    public TrinoFileSystem create(ConnectorIdentity identity)
    {
        return new ViewFsFileSystem(this::resolve, delegate.create(identity), fallback.create(identity));
    }

    @Override
    public TrinoFileSystem create(ConnectorSession session)
    {
        return new ViewFsFileSystem(this::resolve, delegate.create(session), fallback.create(session));
    }

    @Override
    public TrinoFileSystem create(Supplier<ConnectorIdentity> identitySupplier)
    {
        return new ViewFsFileSystem(this::resolve, delegate.create(identitySupplier), fallback.create(identitySupplier));
    }

    record ResolvedLocation(Location mountRoot, Location target)
    {
        ResolvedLocation
        {
            requireNonNull(mountRoot, "mountRoot is null");
            requireNonNull(target, "target is null");
        }
    }
}
