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
package io.trino.server.protocol.spooling;

import io.trino.server.protocol.spooling.TestCoordinatorSegmentResource.FixedEncodingSpoolingManager;
import jakarta.ws.rs.core.Response;
import org.junit.jupiter.api.Test;

import java.util.List;

import static jakarta.ws.rs.core.HttpHeaders.CONTENT_ENCODING;
import static org.assertj.core.api.Assertions.assertThat;

class TestWorkerSegmentResource
{
    @Test
    void testDownloadSetsIdentityEncodingForCompressedSegmentsOnly()
            throws Exception
    {
        for (String encoding : List.of("json+zstd", "json+lz4")) {
            WorkerSegmentResource resource = new WorkerSegmentResource(new FixedEncodingSpoolingManager(encoding));
            Response response = resource.download("seg1", new EmptyHttpHeaders());
            assertThat(response.getStatus()).isEqualTo(200);
            assertThat(response.getHeaderString(CONTENT_ENCODING)).isEqualTo("identity");
        }

        WorkerSegmentResource resource = new WorkerSegmentResource(new FixedEncodingSpoolingManager("json"));
        Response response = resource.download("seg1", new EmptyHttpHeaders());
        assertThat(response.getStatus()).isEqualTo(200);
        assertThat(response.getHeaderString(CONTENT_ENCODING)).isNull();
    }
}
