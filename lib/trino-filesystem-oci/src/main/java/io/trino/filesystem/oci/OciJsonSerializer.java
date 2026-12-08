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

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.ser.BeanPropertyWriter;
import com.fasterxml.jackson.databind.ser.PropertyWriter;
import com.fasterxml.jackson.databind.ser.impl.SimpleBeanPropertyFilter;
import com.fasterxml.jackson.databind.ser.impl.SimpleFilterProvider;
import com.fasterxml.jackson.databind.util.StdDateFormat;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.oracle.bmc.http.client.Serializer;
import com.oracle.bmc.http.client.internal.ExplicitlySetBmcModel;

import java.io.IOException;
import java.text.FieldPosition;
import java.time.format.DateTimeFormatter;
import java.util.Date;

import static com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES;
import static com.fasterxml.jackson.databind.SerializationFeature.WRITE_DATES_AS_TIMESTAMPS;
import static com.oracle.bmc.http.client.internal.ExplicitlySetBmcModel.EXPLICITLY_SET_FILTER_NAME;
import static java.time.ZoneOffset.UTC;

// configured like the SDK's JacksonSerializer, which ships only in its Jersey providers
final class OciJsonSerializer
        implements Serializer
{
    private static final ObjectMapper MAPPER = JsonMapper.builder()
            .disable(FAIL_ON_UNKNOWN_PROPERTIES)
            .disable(WRITE_DATES_AS_TIMESTAMPS)
            .defaultDateFormat(new Rfc3339DateFormat())
            .addModule(new JavaTimeModule())
            .filterProvider(new SimpleFilterProvider().addFilter(EXPLICITLY_SET_FILTER_NAME, new ExplicitlySetFilter()))
            .build();

    @Override
    public <T> T readValue(String value, Class<T> type)
            throws IOException
    {
        return MAPPER.readValue(value, type);
    }

    @Override
    public <T> T readValue(byte[] value, Class<T> type)
            throws IOException
    {
        return MAPPER.readValue(value, type);
    }

    @Override
    public String writeValueAsString(Object value)
            throws IOException
    {
        return MAPPER.writeValueAsString(value);
    }

    private static final class ExplicitlySetFilter
            extends SimpleBeanPropertyFilter
    {
        @Override
        public void serializeAsField(Object pojo, JsonGenerator generator, SerializerProvider provider, PropertyWriter writer)
                throws Exception
        {
            if (((BeanPropertyWriter) writer).get(pojo) != null || ((ExplicitlySetBmcModel) pojo).wasPropertyExplicitlySet(writer.getName())) {
                writer.serializeAsField(pojo, generator, provider);
            }
        }
    }

    // writes dates as the SDK does, with milliseconds and Z; parsing is left to StdDateFormat
    private static final class Rfc3339DateFormat
            extends StdDateFormat
    {
        private static final DateTimeFormatter FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(UTC);

        @Override
        public StringBuffer format(Date date, StringBuffer buffer, FieldPosition position)
        {
            return buffer.append(FORMATTER.format(date.toInstant()));
        }

        // Jackson formats with a clone
        @Override
        public Rfc3339DateFormat clone()
        {
            return new Rfc3339DateFormat();
        }
    }
}
