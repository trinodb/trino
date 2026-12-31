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
package io.trino.plugin.hive;

import io.trino.spi.Page;

import java.util.concurrent.CompletableFuture;

import static io.trino.spi.connector.ConnectorPageSink.NOT_BLOCKED;

public interface FileWriter
{
    long getWrittenBytes();

    long getMemoryUsage();

    void appendRows(Page dataPage);

    /**
     * Completes when the writer can take more rows without blocking the calling thread.
     */
    default CompletableFuture<?> isBlocked()
    {
        return NOT_BLOCKED;
    }

    /**
     * Does the part of the commit that needs local disk space, without waiting for that space.
     * Returns {@code NOT_BLOCKED} when the commit can run without waiting.
     * Otherwise returns a future, and the caller calls this again once it completes.
     */
    default CompletableFuture<?> prepareCommit()
    {
        return NOT_BLOCKED;
    }

    /**
     * Commits written data. Returns rollback action which can be used to clean up on failure.
     */
    RollbackAction commit();

    void rollback();

    long getValidationCpuNanos();

    /**
     * Returns a future that completes when both futures are done.
     */
    static CompletableFuture<?> allBlocked(CompletableFuture<?> blocked, CompletableFuture<?> writerBlocked)
    {
        if (writerBlocked.isDone()) {
            return blocked;
        }
        if (blocked.isDone()) {
            return writerBlocked;
        }
        return CompletableFuture.allOf(blocked, writerBlocked);
    }
}
