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

import com.google.inject.Inject;
import com.oracle.bmc.objectstorage.ObjectStorageClient;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.spi.security.ConnectorIdentity;
import jakarta.annotation.PreDestroy;

import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.function.Supplier;

import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static java.lang.Math.toIntExact;
import static java.util.concurrent.Executors.newCachedThreadPool;

public class OciFileSystemFactory
        implements TrinoFileSystemFactory
{
    private final Optional<String> namespace;
    private final int partSize;
    private final ObjectStorageClient client;
    private final ExecutorService uploadExecutor;

    @Inject
    public OciFileSystemFactory(OciFileSystemConfig config, OciClientFactory clientFactory)
    {
        this.namespace = config.getNamespace();
        this.partSize = toIntExact(config.getStreamingPartSize().toBytes());
        this.client = clientFactory.create();
        this.uploadExecutor = newCachedThreadPool(daemonThreadsNamed("oci-upload-%s"));
    }

    @PreDestroy
    public void stop()
    {
        try {
            uploadExecutor.shutdownNow();
        }
        finally {
            client.close();
        }
    }

    @Override
    public TrinoFileSystem create(ConnectorIdentity identity)
    {
        return new OciFileSystem(client, uploadExecutor, namespace, partSize);
    }

    @Override
    public TrinoFileSystem create(Supplier<ConnectorIdentity> identitySupplier)
    {
        return new OciFileSystem(client, uploadExecutor, namespace, partSize);
    }
}
