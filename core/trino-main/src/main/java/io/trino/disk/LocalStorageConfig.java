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
package io.trino.disk;

import com.google.common.collect.ImmutableList;
import io.airlift.configuration.Config;
import io.airlift.configuration.ConfigDescription;
import io.airlift.configuration.validation.FileExists;
import jakarta.validation.constraints.AssertTrue;

import java.nio.file.Path;
import java.util.List;

import static com.google.common.collect.ImmutableList.toImmutableList;

public class LocalStorageConfig
{
    public static final String LOCAL_STORAGE_PATH = "node.local-storage-path";

    private List<Path> localStoragePaths = ImmutableList.of();

    // The paths have to exist, so that spill and cache do not fill the system disk when a disk is not mounted
    public List<@FileExists Path> getLocalStoragePaths()
    {
        return localStoragePaths;
    }

    @Config(LOCAL_STORAGE_PATH)
    @ConfigDescription("Directory on a fast local disk for data that can be lost at any time, shared by spill and the file system cache. Use a comma-separated list with one directory for each disk.")
    public LocalStorageConfig setLocalStoragePaths(List<String> localStoragePaths)
    {
        this.localStoragePaths = localStoragePaths.stream()
                .map(Path::of)
                .collect(toImmutableList());
        return this;
    }

    @AssertTrue(message = LOCAL_STORAGE_PATH + " must not contain a directory twice, or a directory inside another one")
    public boolean isLocalStoragePathsDisjoint()
    {
        List<Path> paths = localStoragePaths.stream()
                .map(path -> path.toAbsolutePath().normalize())
                .collect(toImmutableList());
        for (int i = 0; i < paths.size(); i++) {
            for (int j = 0; j < paths.size(); j++) {
                if (i != j && paths.get(i).startsWith(paths.get(j))) {
                    return false;
                }
            }
        }
        return true;
    }

    public List<String> spillDirectories()
    {
        return directories("spill");
    }

    public List<String> cacheDirectories()
    {
        return directories("cache");
    }

    private List<String> directories(String name)
    {
        return localStoragePaths.stream()
                .map(path -> path.resolve(name).toString())
                .collect(toImmutableList());
    }
}
