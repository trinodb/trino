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
package io.trino.plugin.hudi.partition;

import com.google.common.collect.ImmutableList;
import io.trino.filesystem.Location;
import io.trino.metastore.Column;
import io.trino.metastore.HiveMetastore;
import io.trino.metastore.Partition;
import io.trino.metastore.Table;
import io.trino.plugin.hive.HiveColumnHandle;
import io.trino.plugin.hive.HivePartitionKey;
import io.trino.spi.TrinoException;
import io.trino.spi.predicate.TupleDomain;

import java.util.List;
import java.util.Optional;

import static com.google.common.base.MoreObjects.toStringHelper;
import static io.trino.metastore.Partitions.toPartitionValues;
import static io.trino.plugin.hudi.HudiErrorCode.HUDI_PARTITION_NOT_FOUND;
import static io.trino.plugin.hudi.HudiUtil.buildPartitionKeys;
import static io.trino.plugin.hudi.HudiUtil.partitionMatchesPredicates;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

public class HiveHudiPartitionInfo
        implements HudiPartitionInfo
{
    public static final String NON_PARTITION = "";

    private static final PartitionState MISSING = new PartitionState.Missing();
    private static final PartitionState NON_PARTITION_STATE = new PartitionState.Loaded(NON_PARTITION, ImmutableList.of());

    private final Table table;
    private final List<HiveColumnHandle> partitionColumnHandles;
    private final TupleDomain<HiveColumnHandle> constraintSummary;
    private final String hivePartitionName;
    private final List<Column> partitionColumns;
    private final HiveMetastore hiveMetastore;
    private volatile PartitionState state;

    public HiveHudiPartitionInfo(
            String hivePartitionName,
            List<Column> partitionColumns,
            List<HiveColumnHandle> partitionColumnHandles,
            TupleDomain<HiveColumnHandle> constraintSummary,
            Table table,
            HiveMetastore hiveMetastore)
    {
        this.table = requireNonNull(table, "table is null");
        this.partitionColumnHandles = ImmutableList.copyOf(requireNonNull(partitionColumnHandles, "partitionColumnHandles is null"));
        this.constraintSummary = requireNonNull(constraintSummary, "constraintSummary is null");
        this.hivePartitionName = requireNonNull(hivePartitionName, "hivePartitionName is null");
        this.partitionColumns = ImmutableList.copyOf(requireNonNull(partitionColumns, "partitionColumns is null"));
        this.hiveMetastore = requireNonNull(hiveMetastore, "hiveMetastore is null");
        if (this.partitionColumns.isEmpty() || this.hivePartitionName.equals(NON_PARTITION)) {
            this.state = NON_PARTITION_STATE;
        }
    }

    @Override
    public String getRelativePartitionPath()
    {
        return getLoadedState().relativePartitionPath();
    }

    @Override
    public List<HivePartitionKey> getHivePartitionKeys()
    {
        return getLoadedState().hivePartitionKeys();
    }

    @Override
    public boolean doesMatchPredicates()
    {
        if (hivePartitionName.equals(NON_PARTITION)) {
            return true;
        }
        return partitionMatchesPredicates(table.getSchemaTableName(), hivePartitionName, partitionColumnHandles, constraintSummary);
    }

    @Override
    public void loadPartitionInfo(Optional<Partition> partition)
    {
        requireNonNull(partition, "partition is null");
        if (partition.isEmpty()) {
            this.state = MISSING;
            return;
        }
        String relativePartitionPath = getRelativePartitionPath(
                Location.of(table.getStorage().getLocation()),
                Location.of(partition.get().getStorage().getLocation()));
        List<HivePartitionKey> hivePartitionKeys = buildPartitionKeys(partitionColumns, partition.get().getValues());
        this.state = new PartitionState.Loaded(relativePartitionPath, hivePartitionKeys);
    }

    private PartitionState.Loaded getLoadedState()
    {
        PartitionState current = this.state;
        if (current == null) {
            loadPartitionInfo(hiveMetastore.getPartition(table, toPartitionValues(hivePartitionName)));
            current = this.state;
        }
        return switch (current) {
            case PartitionState.Loaded loaded -> loaded;
            case PartitionState.Missing _ -> throw new TrinoException(HUDI_PARTITION_NOT_FOUND, format("Cannot find partition in Hive Metastore: %s", hivePartitionName));
        };
    }

    private static String getRelativePartitionPath(Location baseLocation, Location fullPartitionLocation)
    {
        String basePath = baseLocation.path();
        String fullPartitionPath = fullPartitionLocation.path();

        if (!fullPartitionPath.startsWith(basePath)) {
            throw new IllegalArgumentException("Partition location does not belong to base-location");
        }

        String baseLocationParent = baseLocation.parentDirectory().path();
        String baseLocationName = baseLocation.fileName();
        int partitionStartIndex = fullPartitionPath.indexOf(
                baseLocationName,
                baseLocationParent == null ? 0 : baseLocationParent.length());
        // Partition-Path could be empty for non-partitioned tables
        boolean isNonPartitionedTable = partitionStartIndex + baseLocationName.length() == fullPartitionPath.length();
        return isNonPartitionedTable ? NON_PARTITION : fullPartitionPath.substring(partitionStartIndex + baseLocationName.length() + 1);
    }

    @Override
    public String toString()
    {
        PartitionState current = this.state;
        List<HivePartitionKey> hivePartitionKeys = null;
        if (current instanceof PartitionState.Loaded loaded) {
            hivePartitionKeys = loaded.hivePartitionKeys();
        }
        return toStringHelper(this)
                .add("databaseName", table.getDatabaseName())
                .add("tableName", table.getTableName())
                .add("hivePartitionName", hivePartitionName)
                .add("hivePartitionKeys", hivePartitionKeys)
                .toString();
    }

    private sealed interface PartitionState
    {
        record Loaded(String relativePartitionPath, List<HivePartitionKey> hivePartitionKeys)
                implements PartitionState
        {
            public Loaded
            {
                requireNonNull(relativePartitionPath, "relativePartitionPath is null");
                hivePartitionKeys = ImmutableList.copyOf(hivePartitionKeys);
            }
        }

        record Missing()
                implements PartitionState {}
    }
}
