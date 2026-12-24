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
package io.trino;

import com.google.common.net.MediaType;

public final class TrinoMediaTypes
{
    public static final String TRINO_PAGES = "application/x-trino-pages";
    public static final MediaType TRINO_PAGES_TYPE = MediaType.create("application", "x-trino-pages");

    public static final String TRINO_EXCHANGE_STREAM = "application/x-trino-exchange-stream";
    public static final MediaType TRINO_EXCHANGE_STREAM_TYPE = MediaType.create("application", "x-trino-exchange-stream");

    private TrinoMediaTypes() {}
}
