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

import com.google.errorprone.annotations.ThreadSafe;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.LongAdder;
import java.util.zip.CRC32C;

import static java.lang.Math.clamp;
import static java.lang.Math.min;
import static java.nio.file.StandardCopyOption.ATOMIC_MOVE;
import static java.nio.file.StandardCopyOption.REPLACE_EXISTING;

/**
 * Approximate, decaying count of the recent accesses of each page, in a fixed amount of memory. Every
 * page maps to three saturating 4 bit counters and its count is the smallest of them, so a
 * collision can only make a page look more popular than it is.
 * <p>
 * Counting takes no locks and a lost update only makes a count slightly too small.
 */
@ThreadSafe
final class AccessSketch
{
    private static final int MAGIC = 0x54524E53;
    private static final int HASHES = 3;
    private static final int COUNTERS_PER_WORD = 16;
    private static final int COUNTERS_PER_PAGE = 4;
    private static final int MAX_COUNT = 15;
    // Fewer let a new working set replace the old one sooner, more keep popular pages during longer scans
    private static final int ACCESSES_PER_PAGE_BEFORE_AGING = 2;
    private static final int MIN_WORDS = 1 << 10;
    // 32 MB, enough for 16 TB of 1 MB pages
    private static final int MAX_WORDS = 1 << 22;

    private final AtomicLongArray words;
    private final long counterMask;
    private final long accessesBeforeAging;
    private final LongAdder accesses = new LongAdder();
    // Only accessed by the maintenance thread
    private long accessesAtLastAging;

    private AccessSketch(AtomicLongArray words, long pageCapacity)
    {
        this.words = words;
        this.accessesBeforeAging = pageCapacity * ACCESSES_PER_PAGE_BEFORE_AGING;
        this.counterMask = (long) words.length() * COUNTERS_PER_WORD - 1;
    }

    /**
     * Restores the sketch saved in the given file, or returns an empty one when the file is
     * missing, damaged, or was saved for another capacity. Losing it only affects which pages are
     * evicted first.
     */
    static AccessSketch load(Path path, long pageCapacity)
            throws IOException
    {
        long requiredWords = pageCapacity * COUNTERS_PER_PAGE / COUNTERS_PER_WORD;
        int wordCount = Integer.highestOneBit(clamp(requiredWords, MIN_WORDS, MAX_WORDS) * 2 - 1);
        AtomicLongArray words = new AtomicLongArray(wordCount);

        ByteBuffer data;
        try {
            if (Files.size(path) != fileSize(wordCount)) {
                return new AccessSketch(words, pageCapacity);
            }
            data = ByteBuffer.wrap(Files.readAllBytes(path));
        }
        catch (NoSuchFileException _) {
            return new AccessSketch(words, pageCapacity);
        }
        if (data.limit() == fileSize(wordCount) && data.getInt() == MAGIC && data.getInt() == checksum(data)) {
            for (int i = 0; i < wordCount; i++) {
                words.setPlain(i, data.getLong());
            }
        }
        return new AccessSketch(words, pageCapacity);
    }

    void save(Path temporary, Path target)
            throws IOException
    {
        ByteBuffer data = ByteBuffer.allocate(fileSize(words.length()));
        data.position(2 * Integer.BYTES);
        for (int i = 0; i < words.length(); i++) {
            data.putLong(words.get(i));
        }
        data.position(2 * Integer.BYTES);
        data.putInt(0, MAGIC).putInt(Integer.BYTES, checksum(data));
        try {
            Files.write(temporary, data.array());
            Files.move(temporary, target, ATOMIC_MOVE, REPLACE_EXISTING);
        }
        finally {
            Files.deleteIfExists(temporary);
        }
    }

    void recordAccess(long pageHash)
    {
        accesses.increment();
        for (int i = 0; i < HASHES; i++) {
            long counter = counter(pageHash, i);
            int index = (int) (counter / COUNTERS_PER_WORD);
            long word = words.get(index);
            if (count(word, counter) < MAX_COUNT) {
                words.compareAndSet(index, word, word + (1L << shift(counter)));
            }
        }
    }

    int accesses(long pageHash)
    {
        int accesses = MAX_COUNT;
        for (int i = 0; i < HASHES; i++) {
            long counter = counter(pageHash, i);
            accesses = min(accesses, count(words.get((int) (counter / COUNTERS_PER_WORD)), counter));
        }
        return accesses;
    }

    /**
     * Halves all counts once enough accesses were recorded since the last time, so pages that are no
     * longer read lose their protection. Must only be called by the maintenance thread.
     */
    void ageIfNeeded()
    {
        long currentAccesses = accesses.sum();
        if (currentAccesses - accessesAtLastAging < accessesBeforeAging) {
            return;
        }
        accessesAtLastAging = currentAccesses;
        for (int i = 0; i < words.length(); i++) {
            words.getAndUpdate(i, word -> (word >>> 1) & 0x7777_7777_7777_7777L);
        }
    }

    private long counter(long pageHash, int index)
    {
        return (pageHash + index * (PageId.mix(pageHash) | 1)) & counterMask;
    }

    private static int count(long word, long counter)
    {
        return (int) (word >>> shift(counter)) & MAX_COUNT;
    }

    private static int shift(long counter)
    {
        return (int) (counter % COUNTERS_PER_WORD) * 4;
    }

    private static int fileSize(int wordCount)
    {
        return 2 * Integer.BYTES + wordCount * Long.BYTES;
    }

    private static int checksum(ByteBuffer data)
    {
        CRC32C checksum = new CRC32C();
        checksum.update(data.duplicate());
        return (int) checksum.getValue();
    }
}
