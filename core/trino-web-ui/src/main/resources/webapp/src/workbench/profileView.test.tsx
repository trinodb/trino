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
import fixture from './profile.before.fixture.json'
import { buildProfile, QueryInfo, QueryPlan } from './profile'
import { Comparison, Findings, OperatorTable, ProfilePanel, Timeline } from './ProfileView'
import { HistoryEntry } from './store'

// Rendered to markup, as in components.test.tsx. The graph needs a browser to measure itself and is
// covered by the checks against a live coordinator.
const profile = buildProfile(fixture.info as unknown as QueryInfo, fixture.plan as QueryPlan)

const entry = (values: Partial<HistoryEntry>): HistoryEntry => ({
    id: 'a',
    queryId: 'earlier',
    sql: 'SELECT 1',
    startedAt: 1,
    elapsedMillis: 1000,
    status: 'finished',
    rows: 1,
    metrics: profile.metrics,
    ...values,
})

describe('profile views', () => {
    test('the operator table shows estimates next to measured rows and what was pushed down', () => {
        const html = renderToStaticMarkup(<OperatorTable profile={profile} />)
        expect(html).toContain('TableScan databricks.telemetry.issue')
        expect(html).toContain('no estimate')
        expect(html).toContain('filter, filter also in Trino, dynamic filter, 3 columns')
        // the operator that waited longest for its source comes first
        expect(html.indexOf('ScanFilterProject')).toBeLessThan(html.indexOf('Aggregate'))
    })

    test('the timeline has the phases and one bar per stage', () => {
        const html = renderToStaticMarkup(<Timeline profile={profile} />)
        for (const label of ['Queued', 'Planning', 'Execution', 'Stage 0', 'Stage 3']) {
            expect(html).toContain(label)
        }
    })

    test('findings show their evidence and what to change', () => {
        const html = renderToStaticMarkup(<Findings findings={profile.findings} onSelect={() => {}} />)
        expect(html).toContain('Join builds its hash table on the larger side')
        expect(html).toContain('206,882 rows')
        expect(html).toContain('default_filter_factor_enabled')
        expect(renderToStaticMarkup(<Findings findings={[]} />)).toContain('Nothing stands out')
    })

    test('a run is compared with the previous run of the same statement', () => {
        const current = { ...profile.metrics, elapsedMillis: profile.metrics.elapsedMillis / 2, processedRows: 484 }
        const history = [
            entry({ id: 'now', queryId: 'q' }),
            entry({ id: 'other', sql: 'SELECT 2' }),
            entry({ id: 'previous', sql: 'SELECT  1' }),
        ]
        const html = renderToStaticMarkup(<Comparison current={current} sql="SELECT 1" queryId="q" history={history} />)
        expect(html).toContain('-50%')
        expect(html).toContain('Input rows of all stages')
        expect(html).not.toContain('different statement')
    })

    test('comparing with another statement is marked, and no earlier run is explained', () => {
        const history = [entry({ id: 'now', queryId: 'q' }), entry({ id: 'other', sql: 'SELECT 2' })]
        expect(
            renderToStaticMarkup(<Comparison current={profile.metrics} sql="SELECT 1" queryId="q" history={history} />)
        ).toContain('different statement')
        expect(
            renderToStaticMarkup(
                <Comparison current={profile.metrics} sql="SELECT 1" queryId="earlier" history={[entry({})]} />
            )
        ).toContain('to compare two runs')
        // a failed run has no measurements worth comparing with
        const failed = [entry({ id: 'now', queryId: 'q' }), entry({ id: 'failed', status: 'failed' })]
        expect(
            renderToStaticMarkup(<Comparison current={profile.metrics} sql="SELECT 1" queryId="q" history={failed} />)
        ).toContain('to compare two runs')
    })

    test('the panel explains itself before a query has run', () => {
        expect(renderToStaticMarkup(<ProfilePanel />)).toContain('Run a query to see where its time went')
    })
})
