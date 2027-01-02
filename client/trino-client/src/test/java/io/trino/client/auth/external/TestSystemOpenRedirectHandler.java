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
package io.trino.client.auth.external;

import org.junit.jupiter.api.Test;

import java.net.URI;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestSystemOpenRedirectHandler
{
    @Test
    public void testRejectsUriThatIsNotWebAddress()
    {
        assertRejected("file:///tmp/login.html");
        assertRejected("other-application://login");
        assertRejected("/login");
    }

    private static void assertRejected(String uri)
    {
        assertThatThrownBy(() -> new SystemOpenRedirectHandler().redirectTo(URI.create(uri)))
                .isInstanceOf(RedirectException.class)
                .hasMessage("Could not open uri %s, because it is not an absolute http or https uri", uri);
    }
}
