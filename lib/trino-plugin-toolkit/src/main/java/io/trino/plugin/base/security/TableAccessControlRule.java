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
package io.trino.plugin.base.security;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.security.ViewExpression;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.plugin.base.security.TableAccessControlRule.TablePrivilege.GRANT_SELECT;
import static io.trino.plugin.base.security.TableAccessControlRule.TablePrivilege.SELECT;
import static java.util.Objects.requireNonNull;

public class TableAccessControlRule
{
    public static final TableAccessControlRule ALLOW_ALL = new TableAccessControlRule(
            ImmutableSet.copyOf(TablePrivilege.values()),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty());

    private final Set<TablePrivilege> privileges;
    private final Map<String, ColumnConstraint> columnConstraints;
    private final Set<String> restrictedColumns;
    private final Optional<String> filter;
    private final Optional<ExpressionEnvironment> filterEnvironment;
    private final IdentityMatcher identityMatcher;
    private final Optional<UserSubstitutingPattern> schemaPattern;
    private final Optional<UserSubstitutingPattern> tablePattern;

    @JsonCreator
    public TableAccessControlRule(
            @JsonProperty("privileges") Set<TablePrivilege> privileges,
            @JsonProperty("columns") Optional<List<ColumnConstraint>> columns,
            @JsonProperty("filter") Optional<String> filter,
            @JsonProperty("filter_environment") Optional<ExpressionEnvironment> filterEnvironment,
            @JsonProperty("user") Optional<Pattern> userRegex,
            @JsonProperty("role") Optional<Pattern> roleRegex,
            @JsonProperty("group") Optional<Pattern> groupRegex,
            @JsonProperty("schema") Optional<UserSubstitutingPattern> schemaPattern,
            @JsonProperty("table") Optional<UserSubstitutingPattern> tablePattern)
    {
        this.privileges = ImmutableSet.copyOf(requireNonNull(privileges, "privileges is null"));
        this.columnConstraints = Maps.uniqueIndex(columns.orElse(ImmutableList.of()), ColumnConstraint::getName);
        this.restrictedColumns = columnConstraints.values().stream()
                .filter(constraint -> !constraint.isAllowed())
                .map(ColumnConstraint::getName)
                .collect(toImmutableSet());
        this.filter = requireNonNull(filter, "filter is null");
        this.filterEnvironment = requireNonNull(filterEnvironment, "filterEnvironment is null");
        this.identityMatcher = new IdentityMatcher(userRegex, roleRegex, groupRegex);
        this.schemaPattern = requireNonNull(schemaPattern, "schemaPattern is null");
        this.tablePattern = requireNonNull(tablePattern, "tablePattern is null");
    }

    public boolean matches(String user, Set<String> roles, Set<String> groups, SchemaTableName table)
    {
        return identityMatcher.matches(user, roles, groups) &&
                schemaPattern.map(pattern -> pattern.matches(user, table.getSchemaName())).orElse(true) &&
                tablePattern.map(pattern -> pattern.matches(user, table.getTableName())).orElse(true);
    }

    public Set<String> getRestrictedColumns()
    {
        return restrictedColumns;
    }

    public boolean canSelectColumns(Set<String> columnNames)
    {
        return (privileges.contains(SELECT) || privileges.contains(GRANT_SELECT)) && restrictedColumns.stream().noneMatch(columnNames::contains);
    }

    public boolean canSelectAllColumns()
    {
        return (privileges.contains(SELECT) || privileges.contains(GRANT_SELECT)) && restrictedColumns.isEmpty();
    }

    public Set<String> getDeniedColumns(Set<String> columnNames)
    {
        if (!privileges.contains(SELECT) && !privileges.contains(GRANT_SELECT)) {
            return columnNames;
        }
        return restrictedColumns.stream().filter(columnNames::contains).collect(toImmutableSet());
    }

    public Optional<ViewExpression> getColumnMask(String catalog, String schema, String column)
    {
        return Optional.ofNullable(columnConstraints.get(column)).flatMap(constraint ->
                constraint.getMask().map(mask -> ViewExpression.builder()
                        .identity(constraint.getMaskEnvironment().flatMap(ExpressionEnvironment::getUser).orElse(null))
                        .catalog(catalog)
                        .schema(schema)
                        .expression(mask).build()));
    }

    public Optional<ViewExpression> getFilter(String catalog, String schema)
    {
        return filter.map(filter -> ViewExpression.builder()
                .identity(filterEnvironment.flatMap(ExpressionEnvironment::getUser).orElse(null))
                .catalog(catalog)
                .schema(schema)
                .expression(filter)
                .build());
    }

    Optional<AnySchemaPermissionsRule> toAnySchemaPermissionsRule()
    {
        if (privileges.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(new AnySchemaPermissionsRule(identityMatcher, schemaPattern));
    }

    Set<TablePrivilege> getPrivileges()
    {
        return privileges;
    }

    IdentityMatcher getIdentityMatcher()
    {
        return identityMatcher;
    }

    Optional<UserSubstitutingPattern> getSchemaPattern()
    {
        return schemaPattern;
    }

    public enum TablePrivilege
    {
        SELECT, INSERT, DELETE, UPDATE, OWNERSHIP, GRANT_SELECT
    }
}
