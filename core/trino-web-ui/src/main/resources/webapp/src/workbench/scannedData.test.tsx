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
import { describe, expect, test } from 'bun:test'
import { renderToStaticMarkup } from 'react-dom/server'
import { ResultsPanel } from './ResultsPanel'
import { Run } from './store'

describe('scanned data', () => {
    const run = (physicalInputBytes: number, processedRows: number): Run => ({
        status: 'finished',
        sql: 'SELECT 1',
        origin: { lineNumber: 1, column: 1 },
        rows: [],
        rowCount: 0,
        bytes: 0,
        warnings: [],
        startedAt: 1,
        stats: {
            state: 'FINISHED',
            queued: false,
            scheduled: true,
            nodes: 1,
            totalSplits: 1,
            queuedSplits: 0,
            runningSplits: 0,
            completedSplits: 1,
            cpuTimeMillis: 1,
            wallTimeMillis: 1,
            queuedTimeMillis: 0,
            elapsedTimeMillis: 1,
            processedRows,
            processedBytes: 2048,
            physicalInputBytes,
            physicalWrittenBytes: 0,
            peakMemoryBytes: 0,
            spilledBytes: 0,
        },
    })
    const panel = (value: Run, tab: 'results' | 'statistics') =>
        renderToStaticMarkup(
            <ResultsPanel
                run={value}
                pageSize={100}
                tab={tab}
                onTabChange={() => {}}
                mode="split"
                onModeChange={() => {}}
                onExplain={() => {}}
            />
        )

    test('a connector that reports no bytes is not shown as having scanned nothing', () => {
        expect(panel(run(0, 500), 'results')).toContain('scan size not reported')
        expect(panel(run(0, 500), 'results')).not.toContain('0B scanned')
        expect(panel(run(0, 500), 'statistics')).toContain('not reported by the connector')
    })

    test('reported bytes and queries that read nothing are shown as scanned', () => {
        expect(panel(run(4096, 500), 'results')).toContain('4.00KB scanned')
        expect(panel(run(0, 0), 'results')).toContain('0B scanned')
    })
})
