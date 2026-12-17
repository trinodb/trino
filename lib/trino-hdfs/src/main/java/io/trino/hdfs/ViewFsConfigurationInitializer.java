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
package io.trino.hdfs;

import com.google.common.collect.ImmutableSet;
import org.apache.hadoop.conf.Configuration;

import java.util.Set;

import static java.util.Objects.requireNonNull;

/**
 * Unwraps ViewFS overload schemes (such as {@code fs.hdfs.impl=ViewDistributedFileSystem}) back to
 * their target Hadoop file system implementation when Trino's native ViewFS handles mount resolution.
 */
public final class ViewFsConfigurationInitializer
        implements ConfigurationInitializer
{
    private volatile Set<String> unwrappedSchemes = ImmutableSet.of();

    public void setUnwrappedSchemes(Set<String> unwrappedSchemes)
    {
        this.unwrappedSchemes = ImmutableSet.copyOf(requireNonNull(unwrappedSchemes, "unwrappedSchemes is null"));
    }

    @Override
    public void initializeConfiguration(Configuration config)
    {
        for (String scheme : unwrappedSchemes) {
            String implKey = "fs." + scheme + ".impl";
            String targetKey = "fs.viewfs.overload.scheme.target." + scheme + ".impl";
            String targetImpl = config.get(targetKey);
            if (targetImpl != null && !targetImpl.isBlank()) {
                config.set(implKey, targetImpl.trim());
            }
            else if (scheme.equals("hdfs")) {
                config.set(implKey, "org.apache.hadoop.hdfs.DistributedFileSystem");
            }
            else {
                config.unset(implKey);
            }
        }
    }
}
