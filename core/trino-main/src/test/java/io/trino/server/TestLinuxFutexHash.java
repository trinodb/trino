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
package io.trino.server;

import com.google.common.base.Splitter;
import org.junit.jupiter.api.Test;

import java.util.List;

import static com.google.common.base.StandardSystemProperty.OS_NAME;
import static com.google.common.base.StandardSystemProperty.OS_VERSION;
import static org.assertj.core.api.Assertions.assertThat;

class TestLinuxFutexHash
{
    @Test
    void testUseHostTable()
    {
        LinuxFutexHash.useHostTable();

        if (hasProcessTables()) {
            assertThat(LinuxFutexHash.processSlots()).hasValue(0);
        }
    }

    private static boolean hasProcessTables()
    {
        if (!"Linux".equals(OS_NAME.value())) {
            return false;
        }
        List<String> version = Splitter.onPattern("[.-]").splitToList(OS_VERSION.value());
        int major = Integer.parseInt(version.get(0));
        int minor = Integer.parseInt(version.get(1));
        return major > 6 || (major == 6 && minor >= 17);
    }
}
