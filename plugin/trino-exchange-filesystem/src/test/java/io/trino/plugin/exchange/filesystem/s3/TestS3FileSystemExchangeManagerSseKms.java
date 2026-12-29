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
package io.trino.plugin.exchange.filesystem.s3;

import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import io.trino.plugin.exchange.filesystem.AbstractTestExchangeManager;
import io.trino.plugin.exchange.filesystem.FileSystemExchangeManagerFactory;
import io.trino.plugin.exchange.filesystem.TestExchangeManagerContext;
import io.trino.plugin.exchange.filesystem.containers.FlociStorage;
import io.trino.spi.exchange.Exchange;
import io.trino.spi.exchange.ExchangeId;
import io.trino.spi.exchange.ExchangeManager;
import io.trino.spi.exchange.ExchangeSinkHandle;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;

import java.net.URI;

import static io.airlift.testing.Closeables.closeAll;
import static io.trino.plugin.exchange.filesystem.FileSystemExchangeSink.COMMITTED_MARKER_FILE_NAME;
import static io.trino.plugin.exchange.filesystem.s3.ExchangeS3Config.S3SseType.KMS;
import static io.trino.spi.exchange.ExchangeId.createRandomExchangeId;
import static java.util.UUID.randomUUID;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;
import static software.amazon.awssdk.services.s3.model.ServerSideEncryption.AWS_KMS;
import static software.amazon.awssdk.services.s3.model.StorageClass.STANDARD_IA;

public class TestS3FileSystemExchangeManagerSseKms
        extends AbstractTestExchangeManager
{
    private FlociStorage storage;

    @Override
    protected ExchangeManager createExchangeManager()
    {
        storage = new FlociStorage("test-exchange-spooling-" + randomUUID(), KMS);
        storage.start();

        return new FileSystemExchangeManagerFactory().create(
                ImmutableMap.<String, String>builder()
                        .putAll(storage.getExchangeManagerProperties())
                        .put("exchange.s3.storage-class", STANDARD_IA.toString())
                        .buildOrThrow(),
                new TestExchangeManagerContext());
    }

    @Test
    public void testCommittedMarkerIsEncrypted()
            throws Exception
    {
        ExchangeId exchangeId = createRandomExchangeId();
        try (Exchange exchange = getExchangeManager().createExchange(new TestExchangeContext(exchangeId), 1, false)) {
            ExchangeSinkHandle sinkHandle = exchange.addSink(0);
            exchange.noMoreSinks();
            writeData(exchange.instantiateSink(sinkHandle, 0).get(), ImmutableListMultimap.of(0, "0-0-0"), true);

            assertThat(storage.headObjects(key -> key.contains(exchangeId.getId()) && key.endsWith("/" + COMMITTED_MARKER_FILE_NAME)))
                    .extracting(HeadObjectResponse::serverSideEncryption, HeadObjectResponse::ssekmsKeyId, HeadObjectResponse::storageClass)
                    .containsExactly(tuple(AWS_KMS, storage.getKmsKeyId(), STANDARD_IA));
        }
    }

    @Override
    protected void deleteFile(URI file)
    {
        storage.deleteObject(file);
    }

    @AfterAll
    public void cleanUp()
            throws Exception
    {
        closeAll(storage);
        storage = null;
    }
}
