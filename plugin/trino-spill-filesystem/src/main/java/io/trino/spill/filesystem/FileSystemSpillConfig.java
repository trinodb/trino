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
package io.trino.spill.filesystem;

import io.airlift.configuration.Config;
import io.airlift.configuration.ConfigDescription;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.NotNull;

public class FileSystemSpillConfig
{
    private boolean azureEnabled;
    private boolean s3Enabled;
    private boolean gcsEnabled;
    private String location;

    public boolean isAzureEnabled()
    {
        return azureEnabled;
    }

    @Config("fs.azure.enabled")
    @ConfigDescription("Store spilled data in Azure Storage")
    public FileSystemSpillConfig setAzureEnabled(boolean azureEnabled)
    {
        this.azureEnabled = azureEnabled;
        return this;
    }

    public boolean isS3Enabled()
    {
        return s3Enabled;
    }

    @Config("fs.s3.enabled")
    @ConfigDescription("Store spilled data in S3")
    public FileSystemSpillConfig setS3Enabled(boolean s3Enabled)
    {
        this.s3Enabled = s3Enabled;
        return this;
    }

    public boolean isGcsEnabled()
    {
        return gcsEnabled;
    }

    @Config("fs.gcs.enabled")
    @ConfigDescription("Store spilled data in Google Cloud Storage")
    public FileSystemSpillConfig setGcsEnabled(boolean gcsEnabled)
    {
        this.gcsEnabled = gcsEnabled;
        return this;
    }

    @NotNull
    public String getLocation()
    {
        return location;
    }

    @Config("fs.location")
    @ConfigDescription("Directory in object storage for spilled data")
    public FileSystemSpillConfig setLocation(String location)
    {
        this.location = location;
        return this;
    }

    @AssertTrue(message = "At least one of fs.azure.enabled, fs.s3.enabled, or fs.gcs.enabled must be true")
    public boolean isFileSystemEnabled()
    {
        return azureEnabled || s3Enabled || gcsEnabled;
    }

    @AssertTrue(message = "fs.location must end with a slash")
    public boolean isLocationEndingWithSlash()
    {
        return location == null || location.endsWith("/");
    }
}
