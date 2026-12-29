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
package io.trino.blob.cache.local;

import com.google.common.hash.HashCode;

import java.nio.ByteBuffer;
import java.util.zip.CRC32C;

import static io.trino.blob.cache.local.PositionProtection.positionHash;

/**
 * Seals blocks with a CRC32C of the content, combined with a hash of the page id and the position of the
 * block, as an intact block of another page is damage too.
 */
final class ChecksumProtection
        implements PageProtection
{
    @Override
    public int sealSize()
    {
        return Integer.BYTES;
    }

    @Override
    public String fileSuffix()
    {
        return ".crc";
    }

    @Override
    public HashCode protectHash(String purpose, HashCode hash)
    {
        return hash;
    }

    @Override
    public BlockSealer sealer(PageId page)
    {
        long pageHash = page.hash();
        return (blocks, start, block) -> blocks.putInt(checksum(blocks, start, blocks.position() - start) ^ positionHash(pageHash, block));
    }

    @Override
    public BlockOpener opener(PageId page)
    {
        long pageHash = page.hash();
        return (blocks, start, size, block) -> {
            int contentSize = size - Integer.BYTES;
            if (blocks.getInt(start + contentSize) != (checksum(blocks, start, contentSize) ^ positionHash(pageHash, block))) {
                throw new CorruptPageException("Page file block is invalid");
            }
        };
    }

    // Leaves the position and limit of the buffer as they are
    private static int checksum(ByteBuffer data, int start, int length)
    {
        int position = data.position();
        int limit = data.limit();
        CRC32C checksum = new CRC32C();
        checksum.update(data.limit(start + length).position(start));
        data.limit(limit).position(position);
        return (int) checksum.getValue();
    }
}
