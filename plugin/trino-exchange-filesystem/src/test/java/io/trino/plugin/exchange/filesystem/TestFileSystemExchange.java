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
package io.trino.plugin.exchange.filesystem;

import io.trino.spi.QueryId;
import org.junit.jupiter.api.Test;

import java.net.URI;

import static io.trino.plugin.exchange.filesystem.FileSystemExchange.extractQueryId;
import static org.assertj.core.api.Assertions.assertThat;

final class TestFileSystemExchange
{
    @Test
    void testExtractQueryId()
    {
        String queryId = "20261128_101500_00001_abcde";
        QueryId expected = QueryId.valueOf(queryId);

        assertThat(extractQueryId(URI.create("s3://bucket/4550a9." + queryId + ".external-exchange-3.1/"))).hasValue(expected);
        assertThat(extractQueryId(URI.create("s3://bucket/4550a9." + queryId + ".0c3e5f3a-8f1e-4c2b-9a6d-1b2c3d4e5f60.0/"))).hasValue(expected);
        assertThat(extractQueryId(URI.create("s3://bucket/4550a9." + queryId + ".query-results-exchange-" + queryId + ".12/"))).hasValue(expected);

        assertThat(extractQueryId(URI.create("s3://bucket/4550a9." + queryId + ".external-exchange-3.1"))).hasValue(expected);
        assertThat(extractQueryId(URI.create("abfs://container@account.dfs.core.windows.net/exchange/4550a9." + queryId + ".external-exchange-3.1/"))).hasValue(expected);
        assertThat(extractQueryId(URI.create("file:///tmp/exchange/4550a9." + queryId + ".external-exchange-3.1/"))).hasValue(expected);
    }

    @Test
    void testExtractQueryIdRejectsNonExchangeDirectories()
    {
        String queryId = "20261128_101500_00001_abcde";

        assertThat(extractQueryId(URI.create("s3://bucket/backup." + queryId + ".snapshot.tar/"))).isEmpty();
        assertThat(extractQueryId(URI.create("s3://bucket/malformed-directory/"))).isEmpty();
        assertThat(extractQueryId(URI.create("s3://bucket/"))).isEmpty();

        assertThat(extractQueryId(URI.create("s3://bucket/4550A9." + queryId + ".external-exchange-3.1/"))).isEmpty();
        assertThat(extractQueryId(URI.create("s3://bucket/4550a." + queryId + ".external-exchange-3.1/"))).isEmpty();
        assertThat(extractQueryId(URI.create("s3://bucket/4550a9f." + queryId + ".external-exchange-3.1/"))).isEmpty();

        assertThat(extractQueryId(URI.create("s3://bucket/4550a9." + queryId + ".external.exchange.1/"))).isEmpty();
        assertThat(extractQueryId(URI.create("s3://bucket/4550a9." + queryId + ".external-exchange-3.x/"))).isEmpty();

        assertThat(extractQueryId(URI.create("s3://bucket/4550a9.Invalid-Query-Id.external-exchange-3.1/"))).isEmpty();
    }
}
