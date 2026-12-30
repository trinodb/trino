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

import jakarta.ws.rs.core.Cookie;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.MultivaluedHashMap;
import jakarta.ws.rs.core.MultivaluedMap;

import java.util.Date;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Predicate;

class EmptyHttpHeaders
        implements HttpHeaders
{
    private final MultivaluedMap<String, String> headers = new MultivaluedHashMap<>();

    @Override
    public List<String> getRequestHeader(String name)
    {
        return headers.get(name);
    }

    @Override
    public String getHeaderString(String name)
    {
        return headers.getFirst(name);
    }

    @Override
    public boolean containsHeaderString(String name, String valueSeparatorRegex, Predicate<String> valuePredicate)
    {
        return false;
    }

    @Override
    public MultivaluedMap<String, String> getRequestHeaders()
    {
        return headers;
    }

    @Override
    public List<MediaType> getAcceptableMediaTypes()
    {
        return List.of();
    }

    @Override
    public List<Locale> getAcceptableLanguages()
    {
        return List.of();
    }

    @Override
    public MediaType getMediaType()
    {
        return null;
    }

    @Override
    public Locale getLanguage()
    {
        return null;
    }

    @Override
    public Map<String, Cookie> getCookies()
    {
        return Map.of();
    }

    @Override
    public Date getDate()
    {
        return null;
    }

    @Override
    public int getLength()
    {
        return 0;
    }
}
