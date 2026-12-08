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
package io.trino.filesystem.oci;

import io.trino.filesystem.Location;

import java.util.Optional;
import java.util.regex.Pattern;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

record OciLocation(Location location)
{
    private static final Pattern BUCKET_PATTERN = Pattern.compile("[A-Za-z0-9._-]+");
    private static final Pattern NAMESPACE_PATTERN = Pattern.compile("[a-z0-9-]+");

    OciLocation
    {
        requireNonNull(location, "location is null");
        checkArgument(location.scheme().isPresent(), "No scheme for OCI location: %s", location);
        checkArgument(location.scheme().get().equals("oci"), "Wrong scheme for OCI location: %s", location);
        if (location.userInfo().isPresent()) {
            checkArgument(!location.userInfo().get().isEmpty(), "No bucket for OCI location: %s", location);
            checkArgument(location.host().isPresent(), "No namespace for OCI location: %s", location);
            checkArgument(NAMESPACE_PATTERN.matcher(location.host().get()).matches(), "Invalid namespace for OCI location: %s", location);
        }
        else {
            checkArgument(location.host().isPresent(), "No bucket for OCI location: %s", location);
        }
        checkArgument(location.port().isEmpty(), "OCI location contains port: %s", location);
        checkArgument(BUCKET_PATTERN.matcher(location.userInfo().or(location::host).orElseThrow()).matches(), "Invalid bucket name for OCI location: %s", location);
    }

    public String bucket()
    {
        return location.userInfo().or(location::host).orElseThrow();
    }

    public Optional<String> namespace()
    {
        if (location.userInfo().isEmpty()) {
            return Optional.empty();
        }
        return location.host();
    }

    public String key()
    {
        return location.path();
    }

    @Override
    public String toString()
    {
        return location.toString();
    }

    public Location objectLocation(String key)
    {
        if (location.userInfo().isEmpty()) {
            return Location.of("oci://%s/%s".formatted(bucket(), key));
        }
        return Location.of("oci://%s@%s/%s".formatted(bucket(), location.host().orElseThrow(), key));
    }
}
