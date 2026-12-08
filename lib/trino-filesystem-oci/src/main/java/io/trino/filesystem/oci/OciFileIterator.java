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

import com.oracle.bmc.model.BmcException;
import com.oracle.bmc.objectstorage.model.ObjectSummary;
import io.trino.filesystem.FileEntry;
import io.trino.filesystem.FileIterator;

import java.io.IOException;
import java.util.Iterator;
import java.util.Optional;

import static com.google.common.base.Verify.verify;
import static io.trino.filesystem.oci.OciExceptions.handleOciException;
import static java.util.Objects.requireNonNull;

final class OciFileIterator
        implements FileIterator
{
    private final OciLocation location;
    private final Iterator<ObjectSummary> iterator;

    public OciFileIterator(OciLocation location, Iterator<ObjectSummary> iterator)
    {
        this.location = requireNonNull(location, "location is null");
        this.iterator = requireNonNull(iterator, "iterator is null");
    }

    @Override
    public boolean hasNext()
            throws IOException
    {
        try {
            return iterator.hasNext();
        }
        catch (BmcException e) {
            throw handleOciException(e, "Failed to list location: " + location);
        }
    }

    @Override
    public FileEntry next()
            throws IOException
    {
        try {
            ObjectSummary object = iterator.next();

            verify(object.getName().startsWith(location.key()), "OCI listed key [%s] does not start with prefix [%s]", object.getName(), location.key());

            return new FileEntry(
                    location.objectLocation(object.getName()),
                    object.getSize(),
                    object.getTimeModified().toInstant(),
                    Optional.empty());
        }
        catch (BmcException e) {
            throw handleOciException(e, "Failed to list location: " + location);
        }
    }
}
