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
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestOciLocation
{
    @Test
    void testValidUri()
    {
        assertOciUri("oci://bucket@namespace/", "bucket", Optional.of("namespace"), "");
        assertOciUri("oci://bucket@namespace/x", "bucket", Optional.of("namespace"), "x");
        assertOciUri("oci://bucket@namespace/a/b c/d", "bucket", Optional.of("namespace"), "a/b c/d");
        assertOciUri("oci://bucket@namespace/xyz/../foo", "bucket", Optional.of("namespace"), "xyz/../foo");
        assertOciUri("oci://bucket@namespace/..", "bucket", Optional.of("namespace"), "..");
        assertOciUri("oci://bucket@namespace/xyz/%41%xx", "bucket", Optional.of("namespace"), "xyz/%41%xx");
        assertOciUri("oci://bucket/x", "bucket", Optional.empty(), "x");
        assertOciUri("oci://my-bucket_1.data@ns1/x", "my-bucket_1.data", Optional.of("ns1"), "x");
        assertOciUri("oci://bucket@acme-dev/x", "bucket", Optional.of("acme-dev"), "x");
        assertOciUri("oci://bucket@namespace///what//", "bucket", Optional.of("namespace"), "//what//");
    }

    @Test
    void testObjectLocation()
    {
        assertThat(new OciLocation(Location.of("oci://bucket@namespace/x")).objectLocation("a/b"))
                .isEqualTo(Location.of("oci://bucket@namespace/a/b"));
        assertThat(new OciLocation(Location.of("oci://bucket/x")).objectLocation("a/b"))
                .isEqualTo(Location.of("oci://bucket/a/b"));
    }

    @Test
    void testInvalidUri()
    {
        assertThatThrownBy(() -> new OciLocation(Location.of("/abc/xyz")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("No scheme for OCI location: /abc/xyz");

        assertThatThrownBy(() -> new OciLocation(Location.of("s3://abc/xyz")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Wrong scheme for OCI location: s3://abc/xyz");

        assertThatThrownBy(() -> new OciLocation(Location.of("oci:///abc")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("No bucket for OCI location: oci:///abc");

        assertThatThrownBy(() -> new OciLocation(Location.of("oci://@namespace/abc")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("No bucket for OCI location: oci://@namespace/abc");

        assertThatThrownBy(() -> new OciLocation(Location.of("oci://bucket@/abc")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("No namespace for OCI location: oci://bucket@/abc");

        assertThatThrownBy(() -> new OciLocation(Location.of("oci://bucket@namespace:8080/abc")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("OCI location contains port: oci://bucket@namespace:8080/abc");

        assertThatThrownBy(() -> new OciLocation(Location.of("oci://bu$cket@namespace/abc")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Invalid bucket name for OCI location: oci://bu$cket@namespace/abc");

        assertThatThrownBy(() -> new OciLocation(Location.of("oci://bucket@NameSpace/abc")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Invalid namespace for OCI location: oci://bucket@NameSpace/abc");

        assertThatThrownBy(() -> new OciLocation(Location.of("oci://bucket@namespace")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Path missing in file system location: oci://bucket@namespace");
    }

    private static void assertOciUri(String uri, String bucket, Optional<String> namespace, String key)
    {
        var location = Location.of(uri);
        var ociLocation = new OciLocation(location);
        assertThat(ociLocation.location()).as("location").isEqualTo(location);
        assertThat(ociLocation.bucket()).as("bucket").isEqualTo(bucket);
        assertThat(ociLocation.namespace()).as("namespace").isEqualTo(namespace);
        assertThat(ociLocation.key()).as("key").isEqualTo(key);
        assertThat(ociLocation.toString()).as("toString").isEqualTo(uri);
    }
}
