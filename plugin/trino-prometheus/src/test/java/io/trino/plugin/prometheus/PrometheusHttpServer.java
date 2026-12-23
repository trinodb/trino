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
package io.trino.plugin.prometheus;

import com.google.common.io.Resources;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URL;

import static io.trino.plugin.prometheus.PrometheusClient.METRICS_ENDPOINT;
import static java.net.HttpURLConnection.HTTP_INTERNAL_ERROR;
import static java.net.HttpURLConnection.HTTP_OK;

public class PrometheusHttpServer
{
    private final HttpServer server;
    private final URI baseUri;

    public PrometheusHttpServer()
    {
        try {
            server = HttpServer.create(new InetSocketAddress(InetAddress.ofLiteral("127.0.0.1"), 0), 0);
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        server.createContext("/", exchange -> {
            try (exchange) {
                byte[] responseBytes;
                try {
                    String path = exchange.getRequestURI().getPath();
                    URL dataUrl;
                    // allow for special response on Prometheus metrics endpoint
                    if (path.contains(METRICS_ENDPOINT)) {
                        dataUrl = Resources.getResource(PrometheusHttpServer.class, path.split(METRICS_ENDPOINT)[0]);
                    }
                    else {
                        dataUrl = Resources.getResource(PrometheusHttpServer.class, path);
                    }
                    responseBytes = Resources.toByteArray(dataUrl);
                }
                catch (Exception _) {
                    exchange.sendResponseHeaders(HTTP_INTERNAL_ERROR, -1);
                    return;
                }
                exchange.sendResponseHeaders(HTTP_OK, responseBytes.length);
                try (OutputStream output = exchange.getResponseBody()) {
                    output.write(responseBytes);
                }
            }
        });
        server.start();
        baseUri = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
    }

    public void stop()
    {
        server.stop(0);
    }

    public URI resolve(String s)
    {
        return baseUri.resolve(s);
    }
}
