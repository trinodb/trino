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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static io.airlift.configuration.testing.ConfigAssertions.assertFullMapping;
import static io.airlift.configuration.testing.ConfigAssertions.assertRecordedDefaults;
import static io.airlift.configuration.testing.ConfigAssertions.recordDefaults;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestEnforcedFilterColumnsConfig
{
    @Test
    public void testDefaults()
    {
        assertRecordedDefaults(recordDefaults(EnforcedFilterColumnsConfig.class)
                .setEnforcedFilterColumns(ImmutableList.of()));
    }

    @Test
    public void testExplicitPropertyMappings()
    {
        Map<String, String> properties = ImmutableMap.<String, String>builder()
                .put("query.enforced-filter-columns", "mycatalog.myschema.mytable.foo,mycatalog.myschema.mytable.bar,anothercatalog.anotherschema.anothertable.column3")
                .buildOrThrow();

        EnforcedFilterColumnsConfig expected = new EnforcedFilterColumnsConfig()
                .setEnforcedFilterColumns(ImmutableList.of(
                        "mycatalog.myschema.mytable.foo",
                        "mycatalog.myschema.mytable.bar",
                        "anothercatalog.anotherschema.anothertable.column3"));

        assertFullMapping(properties, expected);
    }

    @Test
    public void testInvalidColumn()
    {
        assertThatThrownBy(() -> new EnforcedFilterColumnsConfig().setEnforcedFilterColumns(ImmutableList.of("mycatalog.myschema.mytable")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("expected catalog.schema.table.column");
    }

    @Test
    public void testRegexMatching()
    {
        EnforcedFilterColumnsConfig config = new EnforcedFilterColumnsConfig()
                .setEnforcedFilterColumns(ImmutableList.of(
                        "mycatalog\\.myschema\\.mytable\\.foo",
                        ".*\\..*\\..*\\.bar",
                        "mycatalog\\.myschema\\..*\\.baz",
                        "mycatalog\\..*\\.mytable\\.qux"));

        assertThat(config.getEnforcedFilterColumnsForTable("mycatalog", "myschema", "mytable"))
                .containsExactlyInAnyOrder("foo", "bar", "baz", "qux");
        assertThat(config.getEnforcedFilterColumnsForTable("othercatalog", "otherschema", "othertable"))
                .containsExactly("bar");
        assertThat(config.getEnforcedFilterColumnsForTable("mycatalog", "myschema", "othertable"))
                .containsExactlyInAnyOrder("bar", "baz");
        assertThat(config.getEnforcedFilterColumnsForTable("mycatalog", "otherschema", "mytable"))
                .containsExactlyInAnyOrder("bar", "qux");
        assertThat(config.getEnforcedFilterColumnsForTable("othercatalog", "myschema", "mytable"))
                .containsExactly("bar");
    }

    @Test
    public void testRegexMatchingWithCharacterClass()
    {
        EnforcedFilterColumnsConfig config = new EnforcedFilterColumnsConfig()
                .setEnforcedFilterColumns(ImmutableList.of("mycatalog\\.myschema\\.order\\w*\\.orderkey"));

        assertThat(config.getEnforcedFilterColumnsForTable("mycatalog", "myschema", "orders"))
                .containsExactly("orderkey");
        assertThat(config.getEnforcedFilterColumnsForTable("mycatalog", "myschema", "order_items"))
                .containsExactly("orderkey");
        assertThat(config.getEnforcedFilterColumnsForTable("mycatalog", "myschema", "lineitem"))
                .isEmpty();
    }

    @Test
    public void testPlainDotDelimiterIsBackwardCompatible()
    {
        EnforcedFilterColumnsConfig config = new EnforcedFilterColumnsConfig()
                .setEnforcedFilterColumns(ImmutableList.of("mycatalog.myschema.mytable.foo"));

        assertThat(config.getEnforcedFilterColumnsForTable("mycatalog", "myschema", "mytable"))
                .containsExactly("foo");
    }

    @Test
    public void testRegexMatchingIsCaseInsensitive()
    {
        EnforcedFilterColumnsConfig config = new EnforcedFilterColumnsConfig()
                .setEnforcedFilterColumns(ImmutableList.of("MyCatalog.MySchema.MyTable.Foo"));

        assertThat(config.getEnforcedFilterColumnsForTable("mycatalog", "myschema", "mytable"))
                .containsExactly("foo");
    }

    @Test
    public void testInvalidRegex()
    {
        assertThatThrownBy(() -> new EnforcedFilterColumnsConfig().setEnforcedFilterColumns(ImmutableList.of("mycatalog.myschema.[.foo")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("invalid regular expression");
    }
}
