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

import com.oracle.bmc.http.client.Serializer;
import com.oracle.bmc.objectstorage.model.CreatePreauthenticatedRequestDetails;
import com.oracle.bmc.objectstorage.model.ListObjects;
import com.oracle.bmc.objectstorage.model.ObjectSummary;
import com.oracle.bmc.objectstorage.model.RenameObjectDetails;
import com.oracle.bmc.objectstorage.model.StorageTier;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Date;
import java.util.List;
import java.util.Map;

import static com.oracle.bmc.objectstorage.model.CreatePreauthenticatedRequestDetails.AccessType.ObjectRead;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

final class TestOciJsonSerializer
{
    private static final Serializer SERIALIZER = new OciJsonSerializer();

    @Test
    void testWritesExplicitlySetNull()
            throws Exception
    {
        RenameObjectDetails details = RenameObjectDetails.builder()
                .sourceName("a")
                .newName("b")
                .srcObjIfMatchETag(null)
                .build();
        assertThat(SERIALIZER.writeValueAsString(details))
                .isEqualTo("{\"sourceName\":\"a\",\"newName\":\"b\",\"srcObjIfMatchETag\":null}");
    }

    @Test
    void testWritesDate()
            throws Exception
    {
        CreatePreauthenticatedRequestDetails details = CreatePreauthenticatedRequestDetails.builder()
                .name("par")
                .objectName("o")
                .accessType(ObjectRead)
                .timeExpires(Date.from(Instant.parse("2026-12-08T00:00:00.123Z")))
                .build();
        assertThat(SERIALIZER.writeValueAsString(details))
                .isEqualTo("{\"name\":\"par\",\"objectName\":\"o\",\"accessType\":\"ObjectRead\",\"timeExpires\":\"2026-12-08T00:00:00.123Z\"}");
    }

    @Test
    void testReadsDates()
            throws Exception
    {
        ListObjects listObjects = SERIALIZER.readValue(
                """
                {"objects":[
                  {"name":"a","timeModified":"2026-12-07T10:00:00Z"},
                  {"name":"b","timeModified":"2026-12-07T10:00:00.123+05:30"},
                  {"name":"c","timeModified":"2026-12-07T10:00:00.123456Z"}]}
                """,
                ListObjects.class);
        assertThat(listObjects.getObjects())
                .extracting(object -> object.getTimeModified().toInstant())
                .containsExactly(
                        Instant.parse("2026-12-07T10:00:00Z"),
                        Instant.parse("2026-12-07T04:30:00.123Z"),
                        Instant.parse("2026-12-07T10:00:00.123Z"));
    }

    @Test
    void testReadsUnknownPropertiesAndEnumValues()
            throws Exception
    {
        ListObjects listObjects = SERIALIZER.readValue(
                """
                {"objects":[{"name":"a","storageTier":"Glacier","unknown":{"x":1}}],"nextStartWith":"b"}
                """,
                ListObjects.class);
        assertThat(listObjects.getObjects())
                .extracting(ObjectSummary::getName, ObjectSummary::getStorageTier)
                .containsExactly(tuple("a", StorageTier.UnknownEnumValue));
        assertThat(listObjects.getNextStartWith()).isEqualTo("b");
    }

    @Test
    void testReadsMap()
            throws Exception
    {
        assertThat(SERIALIZER.readValue("{\"exp\":1796688000,\"sub\":\"x\",\"aud\":[\"a\"]}", Map.class))
                .isEqualTo(Map.of("exp", 1796688000, "sub", "x", "aud", List.of("a")));
    }
}
