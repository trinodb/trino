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
package io.trino.execution;

import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestStoredPreparedStatement
{
    @Test
    public void testRoundTrip()
    {
        assertRoundTrip(new StoredPreparedStatement("SELECT 1", Optional.empty()), "SELECT 1");
        assertRoundTrip(new StoredPreparedStatement("SELECT ';'", Optional.of("unicode_ci")), "$collation=unicode_ci;SELECT ';'");
        assertRoundTrip(new StoredPreparedStatement("SELECT 1", Optional.of("unicode_ci pad space")), "$collation=unicode_ci pad space;SELECT 1");
    }

    @Test
    public void testInvalid()
    {
        assertThatThrownBy(() -> StoredPreparedStatement.parse("$collation=unicode_ci"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new StoredPreparedStatement("SELECT 1", Optional.of("a;b")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static void assertRoundTrip(StoredPreparedStatement statement, String stored)
    {
        assertThat(statement.format()).isEqualTo(stored);
        assertThat(StoredPreparedStatement.parse(stored)).isEqualTo(statement);
    }
}
