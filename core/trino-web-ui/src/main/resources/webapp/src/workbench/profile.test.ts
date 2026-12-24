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
import fixture from './profile.before.fixture.json'
import afterFixture from './profile.after.fixture.json'
import {
    buildProfile,
    compareRuns,
    metricsOfStatement,
    parsePushdown,
    QueryInfo,
    QueryPlan,
    sameStatement,
} from './profile'

// The fixture is the query information and the plan that the Web UI API returned for a join of a
// Snowflake table (filtered) with a Databricks table, followed by an aggregation. The numbers
// asserted here are the ones EXPLAIN ANALYZE printed for the same query.
const profile = buildProfile(fixture.info as unknown as QueryInfo, fixture.plan as QueryPlan)
const operator = (name: string, stage: string) => {
    const found = profile.stages.find((item) => item.id === stage)?.operators.find((item) => item.name === name)
    if (!found) throw new Error(`no ${name} in stage ${stage}`)
    return found
}

describe('parsePushdown', () => {
    test('a plain scan requests only its columns', () => {
        expect(
            parsePushdown({
                table: 'databricks:telemetry.issue development.telemetry.issue columns=[code:varchar:STRING, d_id:varchar:STRING]',
            })
        ).toEqual({
            catalog: 'databricks',
            table: 'telemetry.issue',
            columns: 2,
            predicate: false,
            residualFilter: false,
            limit: undefined,
            topN: false,
            aggregation: false,
            join: false,
            dynamicFilter: false,
            remoteQuery: undefined,
        })
    })

    test('a filter that is pushed down and also kept in Trino', () => {
        const pushdown = parsePushdown({
            table: 'snowflake:public.device SOLUTION.PUBLIC.DEVICE constraint on [COUNTRY_NAME] columns=[D_ID:varchar(16777216):VARCHAR]',
            filterPredicate: "(country_name = varchar(16777216) 'Germany')",
            dynamicFilters: '{CAST(d_id AS varchar) = #df_462}',
        })
        expect(pushdown).toMatchObject({ predicate: true, residualFilter: true, dynamicFilter: true, columns: 1 })
    })

    test('a filter that only runs in Trino', () => {
        const pushdown = parsePushdown({
            table: 'databricks:telemetry.device development.telemetry.device columns=[d_id:varchar:STRING, model:varchar:STRING]',
            filterPredicate: "$like(model, LikePattern '[%zz%]')",
        })
        expect(pushdown).toMatchObject({ predicate: false, residualFilter: true })
    })

    test('limit and top-N', () => {
        expect(
            parsePushdown({
                table: 'databricks:telemetry.device development.telemetry.device limit=100 columns=[d_id:varchar:STRING]',
            })
        ).toMatchObject({ limit: 100, topN: false })
        expect(
            parsePushdown({
                table: 'snowflake:public.device SOLUTION.PUBLIC.DEVICE sortOrder=[CREATED_DATE:timestamp(9):TIMESTAMPNTZ DESC NULLS LAST] limit=5 columns=[CREATED_DATE:timestamp(9):TIMESTAMPNTZ]',
            })
        ).toMatchObject({ limit: 5, topN: true })
    })

    test('an aggregation is shown with the statement sent to the source', () => {
        const pushdown = parsePushdown({
            table: 'databricks:Query[SELECT `manufacturer`, count(*) AS `_pfgnrtd_0` FROM `development`.`telemetry`.`device` WHERE `is_deleted` = ? GROUP BY `manufacturer`] columns=[manufacturer:varchar:STRING, _pfgnrtd_0:bigint:bigint]',
        })
        expect(pushdown).toMatchObject({
            aggregation: true,
            predicate: true,
            join: false,
            columns: 2,
            limit: undefined,
        })
        expect(pushdown?.remoteQuery).toStartWith('SELECT `manufacturer`')
    })

    test('a table named like an attribute is not taken for one', () => {
        expect(parsePushdown({ table: 'memory:default.limit=5 columns=[a:bigint]' })?.limit).toBeUndefined()
        expect(parsePushdown({})).toBeUndefined()
        expect(parsePushdown({ table: 'no catalog' })).toBeUndefined()
    })
})

describe('buildProfile', () => {
    test('query totals', () => {
        expect(profile.state).toBe('FINISHED')
        expect(profile.stages.map((stage) => stage.id)).toEqual(['0', '1', '2', '3'])
        // the Snowflake scan read 240 rows and the Databricks scan the whole table
        expect(profile.sourceRows).toBe(240 + 206882)
        expect(profile.metrics.physicalBytes).toBe(0)
        expect(profile.sourceBytes).toBeGreaterThan(19 * 2 ** 20)
        expect(profile.remoteQueries).toBe(2)
        expect(profile.dynamicFilters).toHaveLength(1)
        expect(profile.dynamicFilters[0].domain).toContain('ranges=17166')
    })

    test('rows of a plan node are those of the operator that hands them on', () => {
        // the hash builder and the dynamic filter collector of the join share its id but emit nothing downstream
        expect(operator('InnerJoin', '2')).toMatchObject({
            outputRows: 4,
            operators: expect.arrayContaining(['HashBuilderOperator', 'LookupJoinOperator']),
        })
        // the partial aggregation shares its id with the operator that sends the stage output
        expect(operator('Aggregate', '2').outputRows).toBe(3)
        expect(operator('GroupId', '2')).toMatchObject({ inputRows: 4, outputRows: 8 })
        expect(operator('LocalExchange', '2').outputRows).toBe(206882)
        expect(operator('RemoteSource', '2')).toMatchObject({ outputRows: 206882 })
        expect(operator('RemoteSource', '2').networkBytes).toBeGreaterThan(0)
    })

    test('scans carry rows read, wait and pushdown', () => {
        const snowflake = operator('ScanFilterProject', '2')
        expect(snowflake).toMatchObject({ sourceRows: 240, outputRows: 3, estimatedRows: undefined })
        expect(snowflake.pushdown).toMatchObject({
            catalog: 'snowflake',
            predicate: true,
            residualFilter: true,
            dynamicFilter: true,
        })
        const databricks = operator('TableScan', '3')
        expect(databricks).toMatchObject({ sourceRows: 206882, outputRows: 206882, estimatedRows: 206882 })
        expect(databricks.sourceReadMillis).toBeGreaterThan(0)
        expect(databricks.pushdown).toMatchObject({ catalog: 'databricks', predicate: false, columns: 2 })
    })

    test('operators are linked within and across stages', () => {
        const join = operator('InnerJoin', '2')
        expect(join.sources).toEqual([operator('ScanFilterProject', '2').key, operator('LocalExchange', '2').key])
        expect(operator('RemoteSource', '2').sources).toEqual([operator('TableScan', '3').key])
        expect(operator('RemoteSource', '0').sources).toEqual([profile.stages[1].operators[0].key])
    })

    test('stages have a position on the timeline', () => {
        for (const stage of profile.stages) {
            expect(stage.startMillis).toBeGreaterThanOrEqual(0)
            expect(stage.endMillis).toBeGreaterThanOrEqual(stage.startMillis ?? 0)
            expect(stage.endMillis).toBeLessThanOrEqual(profile.metrics.elapsedMillis + 1000)
        }
    })

    test('a query without stages has an empty profile', () => {
        const empty = buildProfile({ ...(fixture.info as unknown as QueryInfo), stages: undefined }, {})
        expect(empty.stages).toEqual([])
        expect(empty.findings.every((finding) => finding.operator === undefined)).toBe(true)
    })
})

describe('findings', () => {
    const titles = profile.findings.map((finding) => finding.title)

    test('the join that built on the larger side is reported with its row counts', () => {
        const finding = profile.findings.find((item) =>
            item.title.startsWith('Join builds its hash table on the larger side')
        )
        expect(finding?.kind).toBe('recommendation')
        expect(finding?.evidence).toContain('206,882 rows')
        expect(finding?.evidence).toContain('probe side 3')
        expect(finding?.action).toContain('default_filter_factor_enabled')
        expect(finding?.operator).toBe(operator('InnerJoin', '2').key)
    })

    test('the scan without an estimate is reported, the one with an estimate is not', () => {
        expect(titles).toContain('No row estimate: ScanFilterProject of snowflake.public.device')
        expect(titles.some((title) => title.startsWith('No row estimate') && title.includes('databricks'))).toBe(false)
    })

    test('the transfer that an aggregation in the source would avoid', () => {
        const finding = profile.findings.find(
            (item) => item.title === 'Aggregate databricks.telemetry.issue before the join'
        )
        expect(finding?.evidence).toContain('206,882 rows were transferred')
        expect(finding?.action).toContain('count(DISTINCT) cannot')
    })

    test('bottlenecks name the scan that was waited for and the operator with most CPU', () => {
        // the time in the source is the time on a thread without CPU, not the smaller read time reported
        const scan = operator('TableScan', '3')
        expect(scan.sourceReadMillis).toBeCloseTo(scan.wallMillis - scan.cpuMillis)
        expect(scan.sourceReadMillis).toBeGreaterThan(operator('ScanFilterProject', '2').sourceReadMillis ?? 0)
        expect(titles).toContain('Most time in a source: TableScan of databricks.telemetry.issue')
        expect(titles).toContain('Most CPU: TableScan of databricks.telemetry.issue')
    })

    test('missing physical bytes are explained instead of shown as nothing scanned', () => {
        expect(titles).toContain('Bytes read from storage are not reported')
    })

    test('a filter fully pushed down is not reported as running in Trino', () => {
        expect(titles.some((title) => title.startsWith('Filter runs in Trino'))).toBe(false)
    })

    test('every finding quotes a measurement', () => {
        for (const finding of profile.findings) {
            expect(finding.evidence).toMatch(/\d/)
        }
    })
})

// The same query on the same data, after the planner had a row count for the Snowflake table and an
// estimate for its filter: the join is the other way around and its keys filter the Databricks scan.
describe('the run after the join was reordered', () => {
    const after = buildProfile(afterFixture.info as unknown as QueryInfo, afterFixture.plan as QueryPlan)
    const titles = after.findings.map((finding) => finding.title)

    test('the large table is filtered in its source by the keys of the small one', () => {
        expect(after.sourceRows).toBe(240 + 4)
        const scan = after.stages
            .flatMap((stage) => stage.operators)
            .find((item) => item.pushdown?.catalog === 'databricks')
        expect(scan).toMatchObject({ sourceRows: 4, estimatedRows: 206882 })
        expect(scan?.pushdown?.dynamicFilter).toBe(true)
    })

    test('a probe side that a dynamic filter reduced is not reported as the smaller side', () => {
        expect(titles.some((title) => title.startsWith('Join builds its hash table on the larger side'))).toBe(false)
    })

    test('a scan reduced by a dynamic filter is not a wrong estimate, and an error is reported where it starts', () => {
        expect(titles.some((title) => title.startsWith('Estimate off') && title.includes('databricks'))).toBe(false)
        expect(titles.filter((title) => title.startsWith('Estimate off'))).toEqual([
            'Estimate off by ×293: ScanFilterProject of snowflake.public.device',
        ])
    })

    test('aggregating before the join is not suggested for a table that is cheap to read', () => {
        expect(titles.some((title) => title.startsWith('Aggregate '))).toBe(false)
    })

    test('the comparison with the earlier run shows what the reordering saved', () => {
        const rows = Object.fromEntries(compareRuns(profile.metrics, after.metrics).map((row) => [row.label, row]))
        expect(rows['Input rows of all stages']).toMatchObject({ before: 414004, after: 484 })
        expect(rows['Peak memory'].change).toBeLessThan(-0.9)
        expect(rows['Data sent between stages'].change).toBeLessThan(-0.9)
    })
})

describe('compareRuns', () => {
    const before = profile.metrics
    const after = { ...before, elapsedMillis: before.elapsedMillis / 2, processedRows: 484, peakMemoryBytes: 0 }

    test('changes are relative to the earlier run', () => {
        const rows = Object.fromEntries(compareRuns(before, after).map((row) => [row.label, row]))
        expect(rows['Elapsed time'].change).toBeCloseTo(-0.5)
        expect(rows['Input rows of all stages']).toMatchObject({ before: 414004, after: 484 })
        expect(rows['CPU time'].change).toBe(0)
        expect(rows['Peak memory'].change).toBe(-1)
    })

    test('no change is given when the earlier run measured nothing', () => {
        const rows = compareRuns({ ...before, networkBytes: 0 }, after)
        expect(rows.find((row) => row.label === 'Data sent between stages')?.change).toBeUndefined()
    })
})

test('metricsOfStatement reads the statistics of the client protocol', () => {
    const metrics = metricsOfStatement({
        state: 'FINISHED',
        queued: false,
        scheduled: true,
        nodes: 1,
        totalSplits: 1,
        queuedSplits: 0,
        runningSplits: 0,
        completedSplits: 1,
        cpuTimeMillis: 10,
        wallTimeMillis: 20,
        queuedTimeMillis: 1,
        elapsedTimeMillis: 100,
        processedRows: 5,
        processedBytes: 50,
        physicalInputBytes: 0,
        physicalWrittenBytes: 0,
        peakMemoryBytes: 7,
        spilledBytes: 0,
        planningTimeMillis: 30,
        analysisTimeMillis: 3,
        physicalInputTimeMillis: 40,
    })
    expect(metrics).toEqual({
        elapsedMillis: 100,
        planningMillis: 33,
        cpuMillis: 10,
        peakMemoryBytes: 7,
        processedRows: 5,
        physicalBytes: 0,
        sourceReadMillis: 40,
        networkBytes: 0,
    })
})

test('sameStatement ignores white space', () => {
    expect(sameStatement('SELECT 1\n  FROM t', ' SELECT 1 FROM t ')).toBe(true)
    expect(sameStatement('SELECT 1', 'SELECT 2')).toBe(false)
})
