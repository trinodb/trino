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
package io.trino.filesystem.oci;

import com.oracle.bmc.objectstorage.ObjectStorage;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoOutputFile;
import io.trino.filesystem.TrinoOutputStream;
import io.trino.memory.context.AggregatedMemoryContext;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.concurrent.Executor;

import static io.trino.filesystem.oci.OciOutputStream.putObject;
import static java.util.Objects.requireNonNull;

final class OciOutputFile
        implements TrinoOutputFile
{
    private final Executor uploadExecutor;
    private final ObjectStorage client;
    private final OciLocation location;
    private final String namespace;
    private final int partSize;

    public OciOutputFile(Executor uploadExecutor, ObjectStorage client, OciLocation location, String namespace, int partSize)
    {
        this.uploadExecutor = requireNonNull(uploadExecutor, "uploadExecutor is null");
        this.client = requireNonNull(client, "client is null");
        this.location = requireNonNull(location, "location is null");
        this.namespace = requireNonNull(namespace, "namespace is null");
        this.partSize = partSize;
        location.location().verifyValidFileLocation();
    }

    @Override
    public void createOrOverwrite(byte[] data)
            throws IOException
    {
        putObject(client, location, namespace, false, new ByteArrayInputStream(data), data.length);
    }

    @Override
    public void createExclusive(byte[] data)
            throws IOException
    {
        putObject(client, location, namespace, true, new ByteArrayInputStream(data), data.length);
    }

    @Override
    public TrinoOutputStream create(AggregatedMemoryContext memoryContext)
    {
        return new OciOutputStream(memoryContext, uploadExecutor, client, location, namespace, partSize);
    }

    @Override
    public Location location()
    {
        return location.location();
    }
}
