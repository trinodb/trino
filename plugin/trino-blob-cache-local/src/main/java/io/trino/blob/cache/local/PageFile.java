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

import io.trino.blob.cache.local.PageProtection.BlockOpener;
import io.trino.blob.cache.local.PageProtection.BlockSealer;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.util.function.Supplier;

import static com.google.common.base.Verify.verify;
import static java.lang.Math.ceilDiv;
import static java.lang.Math.min;
import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardOpenOption.CREATE_NEW;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;
import static java.util.Objects.requireNonNull;

/**
 * An open page file, which must not be read by several threads at once. Files are written without fsync, so after a power loss a file may have the
 * right size and the wrong content. Every block served is checked first, as far as the configured
 * {@link PageProtection} goes.
 * <p>
 * The file is a sequence of 4 kB blocks, the size in which disks and the operating system read, so
 * a small read is a single request for only the blocks it needs. Every block can be checked by itself:
 * <pre>
 * byte[] payload, which fills all but the last block
 * long   length of the blob, with the sign bit set on page zero for a remembered length
 * int    write time, or length lookup time on page zero for a remembered length, in seconds since the epoch
 * byte[] seal of the above, see {@link PageProtection}
 * </pre>
 */
final class PageFile
        implements Closeable
{
    static final int FORMAT_VERSION = 2;
    static final int BLOCK_SIZE = 4096;

    static final int METADATA_SIZE = Long.BYTES + Integer.BYTES;
    private static final long REMEMBERED_LENGTH = Long.MIN_VALUE;
    private static final BufferPool BUFFERS = new BufferPool(64 * BLOCK_SIZE);

    private final PageId page;
    private final FileChannel channel;
    private final PageMapping mapping;
    private final IdlePageChannels idleChannels;
    private final long generation;
    private final BlockOpener opener;
    private final int trailerSize;
    private final int fullBlockPayload;
    private final long blobLength;
    private final int payloadLength;
    private boolean closed;

    private PageFile(PageProtection protection, PageId page, FileChannel channel, PageMapping mapping, int pageSize, long blobLength, IdlePageChannels idleChannels, long generation)
    {
        this.page = requireNonNull(page, "page is null");
        this.channel = channel;
        this.mapping = mapping;
        this.idleChannels = idleChannels;
        this.generation = generation;
        this.opener = protection.opener(page);
        this.trailerSize = trailerSize(protection);
        this.fullBlockPayload = BLOCK_SIZE - trailerSize;
        this.blobLength = blobLength;
        this.payloadLength = payloadLength(page, pageSize, blobLength);
    }

    /**
     * Opens the file of a page of a blob of the given length. The content is not checked until it is read.
     */
    static PageFile open(PageProtection protection, Supplier<Path> path, PageId page, int pageSize, long blobLength, PageMapping mapping, IdlePageChannels idleChannels)
            throws IOException
    {
        if (mapping != null && mapping.tryAcquire(page, path, fileSize(protection, payloadLength(page, pageSize, blobLength)))) {
            return new PageFile(protection, page, null, mapping, pageSize, blobLength, null, 0);
        }
        long generation = idleChannels == null ? 0 : idleChannels.generation();
        FileChannel channel = idleChannels == null ? null : idleChannels.take(page);
        if (channel == null) {
            channel = FileChannel.open(path.get(), READ, NOFOLLOW_LINKS);
        }
        return new PageFile(protection, page, channel, null, pageSize, blobLength, idleChannels, generation);
    }

    /**
     * Reads the blob length and timestamp from the first block after checking its seal.
     */
    static BlobMetadata readBlobMetadata(PageProtection protection, Path path, PageId page)
            throws IOException
    {
        ByteBuffer block = BUFFERS.take();
        try (FileChannel channel = FileChannel.open(path, READ, NOFOLLOW_LINKS)) {
            int size = (int) min(channel.size(), BLOCK_SIZE);
            readFully(channel, block.clear().limit(size), 0);
            return readBlobMetadata(protection, page, block);
        }
        finally {
            BUFFERS.release(block);
        }
    }

    static BlobMetadata readBlobMetadata(PageProtection protection, PageId page, ByteBuffer block)
            throws CorruptPageException
    {
        int size = min(block.limit(), BLOCK_SIZE);
        int trailerSize = trailerSize(protection);
        if (size <= trailerSize) {
            throw new CorruptPageException("Page file is truncated");
        }
        protection.opener(page).open(block, 0, size, 0);
        long encodedLength = block.getLong(size - trailerSize);
        long timestampSeconds = Integer.toUnsignedLong(block.getInt(size - trailerSize + Long.BYTES));
        return new BlobMetadata(encodedLength & ~REMEMBERED_LENGTH, timestampSeconds, (encodedLength & REMEMBERED_LENGTH) != 0);
    }

    static void write(PageProtection protection, Path path, PageId page, int pageSize, long blobLength, boolean rememberLength, long timestampSeconds, byte[] data, int offset, int length)
            throws IOException
    {
        verify(length > 0 && length == payloadLength(page, pageSize, blobLength), "Unexpected length of page %s: %s", page, length);

        long encodedLength = rememberLength ? blobLength | REMEMBERED_LENGTH : blobLength;
        BlockSealer sealer = protection.sealer(page);
        int fullBlockPayload = BLOCK_SIZE - trailerSize(protection);
        ByteBuffer file = BUFFERS.take();
        try (FileChannel channel = FileChannel.open(path, CREATE_NEW, WRITE)) {
            file.clear();
            for (int position = 0; position < length; position += fullBlockPayload) {
                int blockStart = file.position();
                file.put(data, offset + position, min(fullBlockPayload, length - position))
                        .putLong(encodedLength)
                        .putInt((int) timestampSeconds);
                sealer.seal(file, blockStart, position / fullBlockPayload);
                if (!file.hasRemaining()) {
                    writeFully(channel, file.flip());
                    file.clear();
                }
            }
            writeFully(channel, file.flip());
        }
        finally {
            BUFFERS.release(file);
        }
    }

    /**
     * Size of the file holding a payload of the given length.
     */
    static long fileSize(PageProtection protection, int payloadLength)
    {
        int trailerSize = trailerSize(protection);
        return payloadLength + (long) ceilDiv(payloadLength, BLOCK_SIZE - trailerSize) * trailerSize;
    }

    private static int trailerSize(PageProtection protection)
    {
        return METADATA_SIZE + protection.sealSize();
    }

    private static int payloadLength(PageId page, int pageSize, long blobLength)
    {
        return (int) min(pageSize, blobLength - page.index() * pageSize);
    }

    PageId page()
    {
        return page;
    }

    boolean isMapped()
    {
        return mapping != null;
    }

    /**
     * Reads a range of the page and returns the timestamp used for expiry, in seconds since the epoch.
     * This is the write time or, for a remembered length on page zero, the length lookup time.
     * The buffer may be partially overwritten when this method fails.
     *
     * @throws CorruptPageException when the file does not hold the page of a blob of the expected length
     */
    long read(int position, byte[] buffer, int offset, int length)
            throws IOException
    {
        verify(!closed, "Page %s is closed", page);
        verify(position >= 0 && length > 0 && length <= payloadLength - position, "Read outside of page %s", page);
        int end = position + length;
        int endBlock = ceilDiv(end, fullBlockPayload);
        long timestampSeconds = 0;
        ByteBuffer blocks = isMapped() ? mapping.buffer() : BUFFERS.take();
        try {
            int block = position / fullBlockPayload;
            while (block < endBlock) {
                int firstBlock = 0;
                int batchEnd = endBlock;
                if (!isMapped()) {
                    firstBlock = block;
                    batchEnd = min(endBlock, firstBlock + blocks.capacity() / BLOCK_SIZE);
                    int size = (batchEnd - firstBlock - 1) * BLOCK_SIZE + blockPayload(batchEnd - 1) + trailerSize;
                    readFully(channel, blocks.clear().limit(size), (long) firstBlock * BLOCK_SIZE);
                }
                for (; block < batchEnd; block++) {
                    int blockStart = (block - firstBlock) * BLOCK_SIZE;
                    int payload = blockPayload(block);
                    opener.open(blocks, blockStart, payload + trailerSize, block);
                    if ((blocks.getLong(blockStart + payload) & ~REMEMBERED_LENGTH) != blobLength) {
                        throw new CorruptPageException("Page is of a blob of another length");
                    }
                    timestampSeconds = Integer.toUnsignedLong(blocks.getInt(blockStart + payload + Long.BYTES));

                    int skipped = position - block * fullBlockPayload;
                    int copied = min(payload - skipped, end - position);
                    blocks.get(blockStart + skipped, buffer, offset, copied);
                    position += copied;
                    offset += copied;
                }
            }
        }
        finally {
            if (!isMapped()) {
                BUFFERS.release(blocks);
            }
        }
        return timestampSeconds;
    }

    private int blockPayload(int block)
    {
        return min(fullBlockPayload, payloadLength - block * fullBlockPayload);
    }

    /**
     * Fills the buffer. A file that can not be read is as useless as a damaged one, so it is
     * reported the same way.
     */
    private static void readFully(FileChannel channel, ByteBuffer target, long filePosition)
            throws IOException
    {
        try {
            while (target.hasRemaining()) {
                int read = channel.read(target, filePosition);
                if (read < 0) {
                    throw new CorruptPageException("Page file is truncated");
                }
                filePosition += read;
            }
        }
        catch (ClosedByInterruptException | CorruptPageException e) {
            throw e;
        }
        catch (IOException e) {
            throw new CorruptPageException("Page file is not readable", e);
        }
    }

    private static void writeFully(FileChannel channel, ByteBuffer data)
            throws IOException
    {
        while (data.hasRemaining()) {
            channel.write(data);
        }
    }

    @Override
    public void close()
            throws IOException
    {
        if (closed) {
            return;
        }
        closed = true;
        if (isMapped()) {
            mapping.release();
        }
        else if (idleChannels != null) {
            idleChannels.release(page, channel, generation);
        }
        else {
            channel.close();
        }
    }

    record BlobMetadata(long length, long timestampSeconds, boolean canRememberLength) {}
}
