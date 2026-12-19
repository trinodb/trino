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
package io.trino.jdbc;

import com.google.common.collect.AbstractIterator;
import io.trino.client.CloseableIterator;
import io.trino.client.QueryStatusInfo;
import io.trino.client.StatementClient;

import java.util.Iterator;
import java.util.List;
import java.util.function.Consumer;

import static com.google.common.base.Verify.verify;
import static io.trino.jdbc.ResultUtils.resultsException;
import static java.util.Collections.emptyIterator;
import static java.util.Objects.requireNonNull;

final class ResultRowsIterator
        extends AbstractIterator<List<Object>>
        implements CloseableIterator<List<Object>>
{
    private final StatementClient client;
    private final Consumer<QueryStats> progressCallback;
    private final WarningsManager warningsManager;
    private Iterator<List<Object>> rows = emptyIterator();
    private boolean firstPage = true;

    ResultRowsIterator(StatementClient client, Consumer<QueryStats> progressCallback, WarningsManager warningsManager)
    {
        this.client = requireNonNull(client, "client is null");
        this.progressCallback = requireNonNull(progressCallback, "progressCallback is null");
        this.warningsManager = requireNonNull(warningsManager, "warningsManager is null");
    }

    @Override
    protected List<Object> computeNext()
    {
        while (!rows.hasNext()) {
            if (!firstPage && !client.advance()) {
                verify(client.isFinished());
                QueryStatusInfo results = client.finalStatusInfo();
                updateStatus(results);
                if (results.getError() != null) {
                    throw new RuntimeException(resultsException(results));
                }
                return endOfData();
            }
            firstPage = false;
            updateStatus(client.currentStatusInfo());
            rows = client.currentRows().iterator();
        }
        return rows.next();
    }

    private void updateStatus(QueryStatusInfo results)
    {
        progressCallback.accept(QueryStats.create(results));
        warningsManager.addWarnings(results.getWarnings());
    }

    @Override
    public void close()
    {
        client.close();
    }
}
