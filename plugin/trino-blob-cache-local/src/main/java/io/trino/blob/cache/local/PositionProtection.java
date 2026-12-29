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

/**
 * Seals blocks with a hash of the page id, the position of the block, and the metadata at its end. It does
 * not cover the payload, but finds blocks that were never written or that hold the content of another
 * page, as a file system can expose both after a power loss. This finds most incomplete writes, but not
 * all: a disk with 512 byte sectors can store the sector with the seal and lose an earlier one of the
 * same block.
 */
final class PositionProtection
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
        return "";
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
        return (blocks, _, block) -> blocks.putInt(seal(blocks, blocks.position(), pageHash, block));
    }

    @Override
    public BlockOpener opener(PageId page)
    {
        long pageHash = page.hash();
        return (blocks, start, size, block) -> {
            int contentEnd = start + size - Integer.BYTES;
            if (blocks.getInt(contentEnd) != seal(blocks, contentEnd, pageHash, block)) {
                throw new CorruptPageException("Page file block is invalid");
            }
        };
    }

    private static int seal(ByteBuffer blocks, int contentEnd, long pageHash, int block)
    {
        int metadataStart = contentEnd - PageFile.METADATA_SIZE;
        long blobLength = blocks.getLong(metadataStart);
        long writeTimeSeconds = blocks.getInt(metadataStart + Long.BYTES);
        return (int) PageId.mix((PageId.mix(pageHash + block) + blobLength) ^ (writeTimeSeconds << Integer.SIZE));
    }

    static int positionHash(long pageHash, int block)
    {
        return (int) PageId.mix(pageHash + block);
    }
}
