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
package io.trino.execution.v2.spill;

import io.trino.spi.spill.SpillObjectInput;
import io.trino.spi.spill.SpillObjectOutput;
import io.trino.spi.spill.SpillObjectStore;

import java.io.IOException;
import java.util.Collection;

import static java.util.Objects.requireNonNull;

/// The store that the registry loaded. Plugins are loaded after the storage is
/// created, so this looks the store up each time. The registry shuts the store
/// down, not this.
final class SpillObjectStoreBridge
        implements SpillObjectStore
{
    private final SpillObjectStoreRegistry registry;

    SpillObjectStoreBridge(SpillObjectStoreRegistry registry)
    {
        this.registry = requireNonNull(registry, "registry is null");
    }

    @Override
    public SpillObjectOutput createObject(String key)
            throws IOException
    {
        return registry.getSpillObjectStore().createObject(key);
    }

    @Override
    public SpillObjectInput openObject(String key, long length)
            throws IOException
    {
        return registry.getSpillObjectStore().openObject(key, length);
    }

    @Override
    public void deleteObjects(Collection<String> keys)
            throws IOException
    {
        registry.getSpillObjectStore().deleteObjects(keys);
    }

    @Override
    public long outputBufferBytes()
    {
        return registry.getSpillObjectStore().outputBufferBytes();
    }

    @Override
    public int inputBufferFactor()
    {
        return registry.getSpillObjectStore().inputBufferFactor();
    }
}
