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

import com.google.inject.Binder;
import io.airlift.configuration.AbstractConfigurationAwareModule;
import io.airlift.units.DataSize;
import io.trino.FeaturesConfig;
import io.trino.disk.DiskDevice;
import io.trino.disk.LocalDiskDevice;
import io.trino.disk.LocalStorageConfig;
import io.trino.execution.TaskManagerConfig;
import io.trino.spiller.NodeSpillConfig;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static com.google.common.math.LongMath.saturatedAdd;
import static io.airlift.configuration.ConfigBinder.configBinder;
import static io.trino.FeaturesConfig.SPILLER_SPILL_PATH;
import static io.trino.disk.LocalStorageConfig.LOCAL_STORAGE_PATH;

/**
 * Sets the defaults of spill from {@link LocalStorageConfig}. Explicit spill properties override them,
 * except for the spill paths, which would name the disks twice. {@link io.trino.cache.CacheManagerRegistry}
 * does the same for the file system cache.
 */
public class LocalStorageModule
        extends AbstractConfigurationAwareModule
{
    @Override
    protected void setup(Binder binder)
    {
        LocalStorageConfig localStorageConfig = buildConfigObject(LocalStorageConfig.class);
        if (localStorageConfig.getLocalStoragePaths().isEmpty()) {
            return;
        }
        // An empty value would also replace the spill paths
        if (getProperty(SPILLER_SPILL_PATH).isPresent()) {
            binder.addError("%s and %s cannot be used together. Remove %s to spill to the disks of %s.", LOCAL_STORAGE_PATH, SPILLER_SPILL_PATH, SPILLER_SPILL_PATH, LOCAL_STORAGE_PATH);
            return;
        }

        List<String> spillDirectories = localStorageConfig.spillDirectories();
        // Spill stays off by default on the stock engine, where it slows down queries that fit in memory. Sessions can still enable it.
        // V2 runs tasks only with the thread-per-driver scheduler.
        TaskManagerConfig taskManagerConfig = buildConfigObject(TaskManagerConfig.class);
        boolean spillEnabled = taskManagerConfig.isV2ExecutionEnabled() && taskManagerConfig.isThreadPerDriverSchedulerEnabled();
        configBinder(binder).bindConfigDefaults(FeaturesConfig.class, config -> {
            config.setSpillerSpillPaths(spillDirectories);
            config.setSpillEnabled(spillEnabled);
        });

        // The disk space manager limits spill to what the disks have room for
        DataSize capacity = DataSize.ofBytes(totalBytes(localStorageConfig.getLocalStoragePaths()));
        configBinder(binder).bindConfigDefaults(NodeSpillConfig.class, config -> {
            config.setMaxSpillPerNode(capacity);
            config.setQueryMaxSpillPerNode(capacity);
        });
    }

    private static long totalBytes(List<Path> paths)
    {
        Set<Object> devices = new HashSet<>();
        long totalBytes = 0;
        for (Path path : paths) {
            try {
                DiskDevice device = LocalDiskDevice.resolve(path);
                if (devices.add(device.key())) {
                    totalBytes = saturatedAdd(totalBytes, device.totalBytes());
                }
            }
            catch (IOException e) {
                throw new UncheckedIOException("Cannot read the disk of %s path %s".formatted(LOCAL_STORAGE_PATH, path), e);
            }
        }
        return totalBytes;
    }
}
