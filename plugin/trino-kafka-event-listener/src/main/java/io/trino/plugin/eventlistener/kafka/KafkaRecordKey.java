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

package io.trino.plugin.eventlistener.kafka;

import io.trino.spi.eventlistener.QueryContext;
import io.trino.spi.eventlistener.QueryMetadata;
import jakarta.annotation.Nullable;

public enum KafkaRecordKey
{
    NONE,
    QUERY_ID,
    USER,
    SOURCE,
    CATALOG,
    ENVIRONMENT;

    @Nullable
    public String extract(QueryMetadata metadata, QueryContext context)
    {
        return switch (this) {
            case NONE -> null;
            case QUERY_ID -> metadata.getQueryId();
            case USER -> context.getUser();
            case SOURCE -> context.getSource().orElse(null);
            case CATALOG -> context.getCatalog().orElse(null);
            case ENVIRONMENT -> context.getEnvironment();
        };
    }
}
