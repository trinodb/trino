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
package io.trino.filesystem.azure;

import com.azure.core.http.HttpClient;
import com.azure.core.http.HttpHeaderName;
import com.azure.core.http.HttpHeaders;
import com.azure.core.http.HttpMethod;
import com.azure.core.http.HttpRequest;
import com.azure.core.http.policy.HttpPipelinePolicy;
import com.azure.core.util.TracingOptions;
import io.airlift.units.DataSize;

import java.util.Base64;
import java.util.Optional;
import java.util.concurrent.ExecutorService;

import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static java.nio.charset.StandardCharsets.UTF_8;

final class TestingAzureFileSystem
{
    static final String DUMMY_KEY = Base64.getEncoder().encodeToString("01234567890123456789012345678901".getBytes(UTF_8));
    static final HttpHeaderName ERROR_CODE_HEADER = HttpHeaderName.fromString("x-ms-error-code");

    private TestingAzureFileSystem() {}

    static boolean isAccessControlRequest(HttpRequest request)
    {
        String query = request.getUrl().getQuery();
        return request.getHttpMethod() == HttpMethod.HEAD && query != null && query.contains("action=getAccessControl");
    }

    static TestHttpResponse hierarchicalNamespaceEnabled(HttpRequest request)
    {
        return new TestHttpResponse(request, 200, new HttpHeaders()
                .set(HttpHeaderName.fromString("x-ms-owner"), "$superuser")
                .set(HttpHeaderName.fromString("x-ms-group"), "$superuser")
                .set(HttpHeaderName.fromString("x-ms-permissions"), "rwxr-x---")
                .set(HttpHeaderName.fromString("x-ms-acl"), "user::rwx,group::r-x,other::---"));
    }

    static TestHttpResponse hierarchicalNamespaceDisabled(HttpRequest request)
    {
        return new TestHttpResponse(request, 400, new HttpHeaders().set(ERROR_CODE_HEADER, "HierarchicalNamespaceNotEnabled"));
    }

    static AzureFileSystem createFileSystem(HttpClient httpClient, ExecutorService executor)
    {
        return createFileSystem(httpClient, executor, (_, next) -> next.process());
    }

    static AzureFileSystem createFileSystem(HttpClient httpClient, ExecutorService executor, HttpPipelinePolicy policy)
    {
        return new AzureFileSystem(
                httpClient,
                policy,
                executor,
                new TracingOptions(),
                new AzureAuthAccessKey(DUMMY_KEY),
                "core.windows.net",
                Optional.empty(),
                DataSize.of(4, MEGABYTE),
                DataSize.of(4, MEGABYTE),
                8,
                DataSize.of(4, MEGABYTE),
                false,
                new AzureUserDelegationKeys(),
                new AzureHierarchicalNamespaceCache());
    }
}
