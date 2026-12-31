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
package io.trino.plugin.base.util;

import com.sun.net.httpserver.HttpServer;

import java.io.Closeable;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;

import static java.net.HttpURLConnection.HTTP_INTERNAL_ERROR;
import static java.net.HttpURLConnection.HTTP_OK;

public class TestingHttpServer
        implements Closeable
{
    private final HttpServer server;
    private final URI baseUri;

    public TestingHttpServer()
    {
        try {
            server = HttpServer.create(new InetSocketAddress(InetAddress.ofLiteral("127.0.0.1"), 0), 0);
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        server.createContext("/", exchange -> {
            try (exchange) {
                byte[] responseAsBytes;
                try {
                    responseAsBytes = Files.readAllBytes(Path.of(exchange.getRequestURI().getPath()));
                }
                catch (Exception _) {
                    exchange.sendResponseHeaders(HTTP_INTERNAL_ERROR, -1);
                    return;
                }
                exchange.sendResponseHeaders(HTTP_OK, responseAsBytes.length);
                try (OutputStream output = exchange.getResponseBody()) {
                    output.write(responseAsBytes);
                }
            }
        });
        server.start();
        baseUri = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
    }

    @Override
    public void close()
    {
        server.stop(0);
    }

    public URI resource(String path)
    {
        return baseUri.resolve(path);
    }
}
