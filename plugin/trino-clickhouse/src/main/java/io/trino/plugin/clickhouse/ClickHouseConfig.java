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
package io.trino.plugin.clickhouse;

import io.airlift.configuration.Config;
import io.airlift.configuration.ConfigDescription;
import io.airlift.configuration.DefunctConfig;
import io.airlift.units.Duration;
import io.airlift.units.MinDuration;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.NotNull;

import java.util.Optional;

import static java.util.concurrent.TimeUnit.MINUTES;

@DefunctConfig("clickhouse.legacy-driver")
public class ClickHouseConfig
{
    // TODO (https://github.com/trinodb/trino/issues/7102) reconsider default behavior
    private boolean mapStringAsVarchar;
    private Optional<String> clusterName = Optional.empty();
    private Duration socketTimeout = new Duration(10, MINUTES);

    public boolean isMapStringAsVarchar()
    {
        return mapStringAsVarchar;
    }

    @Config("clickhouse.map-string-as-varchar")
    @ConfigDescription("Map ClickHouse String and FixedString as varchar instead of varbinary")
    public ClickHouseConfig setMapStringAsVarchar(boolean mapStringAsVarchar)
    {
        this.mapStringAsVarchar = mapStringAsVarchar;
        return this;
    }

    public Optional<String> getClusterName()
    {
        return clusterName;
    }

    @Config("clickhouse.cluster-name")
    @ConfigDescription("Name of the ClickHouse cluster on which DDL statements are executed")
    public ClickHouseConfig setClusterName(String clusterName)
    {
        this.clusterName = Optional.ofNullable(clusterName);
        return this;
    }

    @NotNull
    @MinDuration("1ms")
    public Duration getSocketTimeout()
    {
        return socketTimeout;
    }

    @Config("clickhouse.socket-timeout")
    @ConfigDescription("Maximum time to wait for data from ClickHouse on an open connection, including the request sent to cancel a query")
    public ClickHouseConfig setSocketTimeout(Duration socketTimeout)
    {
        this.socketTimeout = socketTimeout;
        return this;
    }

    @AssertTrue(message = "clickhouse.cluster-name must not be blank")
    public boolean isClusterNameValid()
    {
        return clusterName.map(name -> !name.isBlank()).orElse(true);
    }
}
