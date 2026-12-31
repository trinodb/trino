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

import com.google.common.base.Splitter;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.airlift.configuration.Config;
import io.airlift.configuration.ConfigDescription;
import jakarta.validation.constraints.NotNull;

import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.lang.String.format;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;

public class EnforcedFilterColumnsConfig
{
    private static final int REGEX_FLAGS = Pattern.CASE_INSENSITIVE | Pattern.UNICODE_CASE;

    private List<String> enforcedFilterColumns = ImmutableList.of();
    private List<EnforcedFilterColumn> enforcedFilterColumnsByTable = ImmutableList.of();

    @NotNull
    public List<String> getEnforcedFilterColumns()
    {
        return enforcedFilterColumns;
    }

    @Config("query.enforced-filter-columns")
    @ConfigDescription("Comma-separated list of catalog.schema.table.column entries that must be referenced in the WHERE clause. Catalog, schema and table may be regular expressions; column must be a literal")
    public EnforcedFilterColumnsConfig setEnforcedFilterColumns(List<String> enforcedFilterColumns)
    {
        requireNonNull(enforcedFilterColumns, "enforcedFilterColumns is null");
        this.enforcedFilterColumns = enforcedFilterColumns.stream()
                .map(String::trim)
                .filter(enforcedColumn -> !enforcedColumn.isEmpty())
                .collect(toImmutableList());
        this.enforcedFilterColumnsByTable = parseEnforcedFilterColumns(this.enforcedFilterColumns);
        return this;
    }

    public Set<String> getEnforcedFilterColumnsForTable(String catalogName, String schemaName, String tableName)
    {
        String normalizedCatalog = catalogName.toLowerCase(ENGLISH);
        String normalizedSchema = schemaName.toLowerCase(ENGLISH);
        String normalizedTable = tableName.toLowerCase(ENGLISH);
        ImmutableSet.Builder<String> columns = ImmutableSet.builder();
        for (EnforcedFilterColumn enforcedColumn : enforcedFilterColumnsByTable) {
            if (enforcedColumn.matches(normalizedCatalog, normalizedSchema, normalizedTable)) {
                columns.add(enforcedColumn.columnName());
            }
        }
        return columns.build();
    }

    private static List<EnforcedFilterColumn> parseEnforcedFilterColumns(List<String> enforcedFilterColumns)
    {
        ImmutableList.Builder<EnforcedFilterColumn> result = ImmutableList.builder();
        for (String enforcedColumn : enforcedFilterColumns) {
            List<String> parts = split(enforcedColumn);
            String catalogPattern = parts.get(0).trim();
            String schemaPattern = parts.get(1).trim();
            String tablePattern = parts.get(2).trim();
            String columnName = parts.get(3).trim();
            if (catalogPattern.isEmpty() || schemaPattern.isEmpty() || tablePattern.isEmpty() || columnName.isEmpty()) {
                throw new IllegalArgumentException(format(
                        "Invalid enforced column '%s': expected catalog.schema.table.column",
                        enforcedColumn));
            }

            try {
                result.add(new EnforcedFilterColumn(catalogPattern, schemaPattern, tablePattern, columnName));
            }
            catch (PatternSyntaxException e) {
                throw new IllegalArgumentException(format(
                        "Invalid enforced column '%s': invalid regular expression in catalog, schema or table: %s",
                        enforcedColumn,
                        e.getDescription()), e);
            }
        }
        return result.build();
    }

    private static List<String> split(String value)
    {
        List<String> parts;
        if (value.contains("\\.")) {
            // The catalog, schema and table parts are regular expressions, so the literal dots
            // separating them must be escaped as '\.' to keep the whole value a valid regex.
            parts = Splitter.on("\\.").splitToList(value);
        }
        else {
            // Backward compatible with the plain dot delimiter.
            parts = Splitter.on('.').splitToList(value);
        }
        if (parts.size() != 4) {
            throw new IllegalArgumentException(format(
                    "Invalid enforced column '%s': expected catalog.schema.table.column",
                    value));
        }
        return parts;
    }

    private static final class EnforcedFilterColumn
    {
        private final Pattern catalogPattern;
        private final Pattern schemaPattern;
        private final Pattern tablePattern;
        private final String columnName;

        private EnforcedFilterColumn(String catalogPattern, String schemaPattern, String tablePattern, String columnName)
        {
            this.catalogPattern = Pattern.compile(catalogPattern, REGEX_FLAGS);
            this.schemaPattern = Pattern.compile(schemaPattern, REGEX_FLAGS);
            this.tablePattern = Pattern.compile(tablePattern, REGEX_FLAGS);
            this.columnName = columnName.toLowerCase(ENGLISH);
        }

        private boolean matches(String catalogName, String schemaName, String tableName)
        {
            return catalogPattern.matcher(catalogName).matches()
                    && schemaPattern.matcher(schemaName).matches()
                    && tablePattern.matcher(tableName).matches();
        }

        private String columnName()
        {
            return columnName;
        }
    }
}
