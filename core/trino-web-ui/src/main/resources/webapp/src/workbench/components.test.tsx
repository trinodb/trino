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
import { ReactElement } from 'react'
import { renderToStaticMarkup } from 'react-dom/server'
import { SnackbarContext } from '../components/SnackbarContext'
import { parsePlan } from './plan'
import { PlanView } from './PlanView'
import { History, SavedQueries } from './QueryLists'
import { ResultsPanel, ResultsTab } from './ResultsPanel'
import { Run } from './store'

// Components are rendered to markup, which needs no browser: these tests cover what each
// state shows. Interaction is covered by the checks run against a live coordinator.
const render = (element: ReactElement) =>
    renderToStaticMarkup(
        <SnackbarContext.Provider value={{ showSnackbar: () => {} }}>{element}</SnackbarContext.Provider>
    )

const run = (values: Partial<Run>): Run => ({
    status: 'finished',
    sql: 'SELECT 1',
    origin: { lineNumber: 1, column: 1 },
    rows: [],
    rowCount: 0,
    bytes: 0,
    warnings: [],
    startedAt: 1,
    ...values,
})

const panel = (value?: Run, tab: ResultsTab = 'results', mode: 'split' | 'collapsed' = 'split') =>
    render(
        <ResultsPanel
            run={value}
            pageSize={500}
            tab={tab}
            onTabChange={() => {}}
            mode={mode}
            onModeChange={() => {}}
            onExplain={() => {}}
        />
    )

describe('ResultsPanel', () => {
    test('shows one state per situation', () => {
        expect(panel()).toContain('No results yet')
        expect(panel(run({ status: 'running' }))).toContain('Running')
        expect(panel(run({ status: 'canceled' }))).toContain('Query canceled')
        expect(panel(run({ columns: [{ name: 'a', type: 'bigint' }] }))).toContain('returned no rows (1 columns)')
        expect(panel(run({ updateType: 'INSERT', updateCount: 3 }))).toContain('3 rows affected')

        const failed = panel(
            run({ status: 'failed', error: { message: 'Table not found', errorName: 'TABLE_NOT_FOUND' } })
        )
        expect(failed).toContain('Query failed: TABLE_NOT_FOUND')
        expect(failed).toContain('Table not found')
        expect(failed).toContain('Errors (1)')

        const offline = panel(run({ status: 'failed', connectionLost: true, error: { message: 'cannot be reached' } }))
        expect(offline).toContain('Connection failed')
        expect(offline).not.toContain('Query failed')
    })

    test('shows rows, NULL values and the query summary', () => {
        const html = panel(
            run({
                queryId: '20260101_000000_00001_abcde',
                columns: [
                    { name: 'id', type: 'bigint' },
                    { name: 'name', type: 'varchar' },
                ],
                rows: [[7, null]],
                rowCount: 1,
                elapsedMillis: 1500,
                truncated: 'Result limited to 1 rows',
            })
        )
        expect(html).toContain('20260101_000000_00001_abcde')
        expect(html).toContain('NULL')
        expect(html).toContain('Result limited to 1 rows')
        expect(html).toContain('Resize column name')
        for (const format of ['CSV', 'JSON', 'Excel']) expect(html).toContain(`>${format}<`)
    })

    test('collapsed panel keeps the header and hides the content', () => {
        const html = panel(undefined, 'results', 'collapsed')
        expect(html).toContain('Show results')
        expect(html).not.toContain('No results yet')
    })
})

describe('PlanView', () => {
    test('shows stages, operators and estimates', () => {
        const scan = {
            id: '0',
            name: 'TableScan',
            descriptor: { table: 'tpch:tiny:nation', empty: '' },
            outputs: [{ name: 'name', type: 'varchar(25)' }],
            details: ['name := tpch:name'],
            estimates: [{ outputRowCount: 25, outputSizeInBytes: 'NaN', cpuCost: 0, memoryCost: 0, networkCost: 0 }],
            children: [],
        }
        const output = { ...scan, id: '1', name: 'Output', descriptor: { sourceFragmentIds: '[1]' }, children: [] }
        const remote = { ...output, id: '2', name: 'RemoteSource', estimates: [] }
        const html = render(
            <PlanView stages={parsePlan(JSON.stringify({ '0': { ...output, children: [remote] }, '1': scan }))} />
        )
        expect(html).toContain('Stage 0')
        expect(html).toContain('reads from stage 1')
        expect(html).toContain('TableScan')
        expect(html).toContain('table: tpch:tiny:nation')
        expect(html).not.toContain('empty:')
        expect(html).toContain('~25 rows')
        expect(html).toContain('name varchar(25)')
    })
})

describe('query lists', () => {
    test('list saved queries and history with their actions', () => {
        expect(render(<SavedQueries items={[]} onRun={() => {}} />)).toContain('Saved queries appear here')
        expect(render(<History items={[]} onRun={() => {}} />)).toContain('Queries you run appear here')

        const saved = render(
            <SavedQueries
                items={[{ id: '1', name: 'Nations', sql: 'SELECT * FROM nation', updatedAt: 0 }]}
                onRun={() => {}}
            />
        )
        for (const text of ['Nations', 'Search saved queries', 'Run Nations', 'Rename Nations', 'Delete Nations']) {
            expect(saved).toContain(text)
        }
        const history = render(
            <History
                items={[
                    {
                        id: '1',
                        sql: 'SELECT 42',
                        startedAt: 0,
                        elapsedMillis: 5,
                        status: 'failed',
                        rows: 0,
                        error: 'boom',
                    },
                ]}
                onRun={() => {}}
            />
        )
        for (const text of ['SELECT 42', 'failed', 'Run again', 'Remove from history', 'Clear history']) {
            expect(history).toContain(text)
        }
    })
})
