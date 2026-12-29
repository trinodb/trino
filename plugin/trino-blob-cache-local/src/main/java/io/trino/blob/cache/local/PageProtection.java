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
 * How the blocks of a page file are protected against damage. The content of a block is followed by
 * a seal, which only matches at the same position of the same page. See {@link PageProtectionMode}.
 */
interface PageProtection
{
    /**
     * Size of the seal in bytes.
     */
    int sealSize();

    /**
     * End of the name of all files. Files with another suffix can not be read and are deleted.
     */
    String fileSuffix();

    /**
     * Returns the hash to use in place of the given one, so that file names do not reveal more than
     * the content of the files does.
     */
    HashCode protectHash(String purpose, HashCode hash);

    /**
     * Returns the sealer for a single write of the given page.
     */
    BlockSealer sealer(PageId page);

    /**
     * Returns the opener for a single file of the given page.
     */
    BlockOpener opener(PageId page);

    /**
     * Not thread safe.
     */
    interface BlockSealer
    {
        /**
         * Protects the content between the given start and the position of the buffer, and appends the
         * seal. Must be called at most once for each block.
         */
        void seal(ByteBuffer blocks, int start, int block);
    }

    /**
     * Not thread safe.
     */
    interface BlockOpener
    {
        /**
         * Checks the block of the given size, including the seal, and makes its content readable in the
         * buffer. The limit of the buffer must not be before the end of the block.
         */
        void open(ByteBuffer blocks, int start, int size, int block)
                throws CorruptPageException;
    }
}
