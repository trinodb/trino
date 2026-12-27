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
package io.trino.plugin.deltalake.transactionlog.writer;

import io.trino.filesystem.Location;
import io.trino.spi.TrinoException;

import static io.trino.plugin.deltalake.DeltaLakeErrorCode.DELTA_LAKE_COMMIT_STATE_UNKNOWN;

/**
 * Exception thrown when writing a transaction log entry failed and it is not
 * known whether the entry was stored.
 * <p>
 * The table may already use the files written by the current transaction, so
 * they must not be deleted, and the commit must not be retried.
 */
public class TransactionCommitStateUnknownException
        extends TrinoException
{
    public TransactionCommitStateUnknownException(Location logEntryPath, Throwable cause)
    {
        super(DELTA_LAKE_COMMIT_STATE_UNKNOWN, "Writing Transaction Log entry %s failed and it is unknown whether the entry was stored".formatted(logEntryPath), cause);
    }
}
