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
package io.trino.exchange;

import io.airlift.configuration.Config;
import io.airlift.configuration.ConfigDescription;
import io.airlift.configuration.validation.FileExists;
import io.airlift.units.Duration;
import io.airlift.units.MinDuration;

import java.io.File;
import java.util.Optional;

import static java.util.concurrent.TimeUnit.HOURS;

public class ExchangeManagerConfig
{
    private Optional<File> exchangeManagerConfigFile = Optional.empty();
    private boolean removeOrphanFilesEnabled;
    private Duration removeOrphanFilesInterval = new Duration(4, HOURS);
    private Duration removeOrphanFilesMinRetention = new Duration(12, HOURS);

    public Optional<@FileExists File> getExchangeManagerConfigFile()
    {
        return exchangeManagerConfigFile;
    }

    @Config("exchange-manager.config-file")
    public ExchangeManagerConfig setExchangeManagerConfigFile(File exchangeManagerConfigFile)
    {
        this.exchangeManagerConfigFile = Optional.ofNullable(exchangeManagerConfigFile);
        return this;
    }

    public boolean isRemoveOrphanFilesEnabled()
    {
        return removeOrphanFilesEnabled;
    }

    @Config("exchange-manager.remove-orphan-files.enabled")
    @ConfigDescription("Enables the orphan cleanup job")
    public ExchangeManagerConfig setRemoveOrphanFilesEnabled(boolean removeOrphanFilesEnabled)
    {
        this.removeOrphanFilesEnabled = removeOrphanFilesEnabled;
        return this;
    }

    @MinDuration("1s")
    public Duration getRemoveOrphanFilesInterval()
    {
        return removeOrphanFilesInterval;
    }

    @Config("exchange-manager.remove-orphan-files.interval")
    @ConfigDescription("Time to wait between successive cleanup runs, and maximum duration of a single run")
    public ExchangeManagerConfig setRemoveOrphanFilesInterval(Duration removeOrphanFilesInterval)
    {
        this.removeOrphanFilesInterval = removeOrphanFilesInterval;
        return this;
    }

    @MinDuration("1s")
    public Duration getRemoveOrphanFilesMinRetention()
    {
        return removeOrphanFilesMinRetention;
    }

    @Config("exchange-manager.remove-orphan-files.min-retention")
    @ConfigDescription("Minimum time since a query was created before its exchange data can be deleted")
    public ExchangeManagerConfig setRemoveOrphanFilesMinRetention(Duration removeOrphanFilesMinRetention)
    {
        this.removeOrphanFilesMinRetention = removeOrphanFilesMinRetention;
        return this;
    }
}
