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
import { parseDataSize, parseDuration } from '../utils/utils'
import type { StatementStats } from './statementClient'

// The parts of the query information of the Web UI (api/query/{id}) that a profile is built from

export interface OperatorSummary {
    pipelineId: number
    operatorId: number
    planNodeId: string
    operatorType: string
    inputPositions: number
    outputPositions: number
    outputDataSize: string
    addInputCpu: string
    getOutputCpu: string
    finishCpu: string
    addInputWall: string
    getOutputWall: string
    finishWall: string
    blockedWall: string
    peakUserMemoryReservation: string
    physicalInputPositions: number
    physicalInputReadTime: string
    internalNetworkInputDataSize: string
}

export interface StageInfo {
    stageId: string
    state: string
    plan?: { statsAndCosts?: { stats?: Record<string, { outputRowCount: number | string }> } }
    stageStats: {
        totalCpuTime: string
        totalScheduledTime: string
        totalBlockedTime: string
        peakUserMemoryReservation: string
        outputPositions: number
        outputDataSize: string
        operatorSummaries: OperatorSummary[]
    }
    tasks: { stats: { firstStartTime?: string; lastEndTime?: string } }[]
}

export interface QueryInfo {
    queryId: string
    state: string
    queryStats: {
        createTime: string
        elapsedTime: string
        queuedTime: string
        analysisTime: string
        planningTime: string
        executionTime: string
        totalCpuTime: string
        peakUserMemoryReservation: string
        physicalInputPositions: number
        processedInputPositions: number
        physicalInputDataSize: string
        physicalInputReadTime: string
        processedInputDataSize: string
        internalNetworkInputDataSize: string
        dynamicFiltersStats?: {
            dynamicFilterDomainStats?: {
                dynamicFilterId: string
                simplifiedDomain: string
                collectionDuration?: string
            }[]
        }
    }
    stages?: { stages: StageInfo[] }
}

/** Plan nodes of each stage as api/query/{id}/plan returns them: the root of a stage comes first. */
export type QueryPlan = Record<
    string,
    { id: string; name: string; descriptor: Record<string, string>; details: string[]; sources: string[] }[]
>

/** What a table scan asks its source to do, read from the description of the table handle. */
export interface Pushdown {
    catalog: string
    table: string
    columns: number
    predicate: boolean
    // a filter that Trino evaluates on the rows the source returned
    residualFilter: boolean
    limit?: number
    topN: boolean
    aggregation: boolean
    join: boolean
    dynamicFilter: boolean
    // the statement sent to the source, when the connector shows it
    remoteQuery?: string
}

export interface OperatorProfile {
    // unique in the query: stage number and plan node id
    key: string
    stage: string
    id: string
    name: string
    descriptor: Record<string, string>
    details: string[]
    // keys of the operators this one reads, in the same or in another stage. For a join: probe side, then build side
    sources: string[]
    operators: string[]
    estimatedRows?: number
    // undefined when no operator ran for the plan node
    inputRows?: number
    outputRows?: number
    outputBytes?: number
    cpuMillis: number
    // time on a thread, which includes waiting for a source to answer
    wallMillis: number
    blockedMillis: number
    peakMemoryBytes: number
    // rows read from the source, for a table scan
    sourceRows?: number
    // Time the scan spent in its source: the time it held a thread without using CPU, which is the time the
    // driver waited for the source. The read time a connector reports covers only a part of it: a JDBC scan
    // of 207K rows reported 243 ms of 1.8 s.
    sourceReadMillis?: number
    // data received from another stage, for a remote source
    networkBytes?: number
    pushdown?: Pushdown
}

export interface StageProfile {
    id: string
    state: string
    cpuMillis: number
    wallMillis: number
    blockedMillis: number
    peakMemoryBytes: number
    outputRows: number
    outputBytes: number
    // from the first driver starting to the last one ending, in milliseconds after the query was created
    startMillis?: number
    endMillis?: number
    tasks: number
    operators: OperatorProfile[]
}

export type FindingKind = 'bottleneck' | 'recommendation' | 'note'

export interface Finding {
    kind: FindingKind
    title: string
    // the measurements the finding rests on
    evidence: string
    // what to change, for a recommendation
    action?: string
    operator?: string
}

export interface QueryProfile {
    queryId: string
    state: string
    metrics: RunMetrics
    // rows read from the sources, and their size as Trino holds them
    sourceRows: number
    sourceBytes: number
    queuedMillis: number
    executionMillis: number
    remoteQueries: number
    stages: StageProfile[]
    dynamicFilters: { id: string; domain: string; collectionMillis?: number }[]
    findings: Finding[]
}

/**
 * The measurements kept with a history entry, so that runs can be compared after the server forgot the query.
 * Only what the client protocol reports with a result, and what means the same in the query information.
 */
export interface RunMetrics {
    elapsedMillis: number
    planningMillis: number
    cpuMillis: number
    peakMemoryBytes: number
    // input rows of all stages: rows read from the sources and rows received from other stages
    processedRows: number
    // bytes the connectors report as read from storage: 0 for connectors that cannot tell, such as JDBC ones
    physicalBytes: number
    sourceReadMillis: number
    networkBytes: number
}

const millis = (value?: string) => (value ? (parseDuration(value) ?? 0) : 0)
const bytes = (value?: string) => (value ? (parseDataSize(value) ?? 0) : 0)
const stageNumber = (stageId: string) => stageId.slice(stageId.lastIndexOf('.') + 1)
const isScan = (name: string) => name.includes('Scan')

// operators that end a pipeline without handing rows to the next plan node
const SINKS = new Set(['HashBuilderOperator', 'DynamicFilterSourceOperator', 'LocalExchangeSinkOperator'])
const OUTPUTS = new Set(['TaskOutputOperator', 'PartitionedOutputOperator'])

export function metricsOfStatement(stats: StatementStats): RunMetrics {
    return {
        elapsedMillis: stats.elapsedTimeMillis,
        planningMillis: (stats.planningTimeMillis ?? 0) + (stats.analysisTimeMillis ?? 0),
        cpuMillis: stats.cpuTimeMillis,
        peakMemoryBytes: stats.peakMemoryBytes,
        processedRows: stats.processedRows,
        physicalBytes: stats.physicalInputBytes,
        sourceReadMillis: stats.physicalInputTimeMillis ?? 0,
        networkBytes: stats.internalNetworkInputBytes ?? 0,
    }
}

/** Reads the description of a table handle. Connectors built on the JDBC base show there what was pushed down. */
export function parsePushdown(descriptor: Record<string, string>): Pushdown | undefined {
    const text = descriptor.table
    const separator = text?.indexOf(':') ?? -1
    if (separator <= 0) return undefined
    const catalog = text.slice(0, separator)
    const rest = text.slice(separator + 1)
    const end = rest.lastIndexOf(' columns=[')
    const handle = end < 0 ? rest : rest.slice(0, end)
    const columns = end < 0 ? '' : rest.slice(end + ' columns=['.length, rest.lastIndexOf(']'))
    // an aggregation or a join that was pushed down turns the table into a statement
    const remoteQuery = /^Query\[([\s\S]*)]$/.exec(handle)?.[1]
    const attributes = remoteQuery ? '' : handle
    const limit = /(?:^| )limit=(\d+)/.exec(attributes)?.[1]
    return {
        catalog,
        table: remoteQuery ? 'pushed down statement' : handle.split(' ')[0],
        columns: columns ? columns.split(', ').length : 0,
        predicate: remoteQuery ? /\bWHERE\b/.test(remoteQuery) : attributes.includes(' constraint on ['),
        residualFilter: Boolean(descriptor.filterPredicate),
        limit: limit === undefined ? undefined : Number(limit),
        topN: attributes.includes(' sortOrder=['),
        aggregation:
            remoteQuery !== undefined &&
            /\bGROUP BY\b|\b(count|sum|avg|min|max|stddev\w*|var\w*|covar\w*|corr)\(/i.test(remoteQuery),
        join: remoteQuery !== undefined && /\bJOIN\b/.test(remoteQuery),
        dynamicFilter: Boolean(descriptor.dynamicFilters) && descriptor.dynamicFilters !== '{}',
        remoteQuery,
    }
}

function operatorProfile(
    stage: StageInfo,
    node: QueryPlan[string][number],
    summaries: OperatorSummary[]
): OperatorProfile {
    const number = stageNumber(stage.stageId)
    const ran = summaries
        .filter((summary) => summary.planNodeId === node.id)
        .sort((left, right) => left.pipelineId - right.pipelineId || left.operatorId - right.operatorId)
    // The operators of a plan node share its id. The node's output is what its last operator hands to the next
    // node, so operators that only feed a hash table or send the output of the stage are left out.
    const emitting = ran.filter((summary) => !SINKS.has(summary.operatorType))
    const own = emitting.filter((summary) => !OUTPUTS.has(summary.operatorType))
    const candidates = own.length ? own : emitting
    const last = candidates[candidates.length - 1] as OperatorSummary | undefined
    const estimate = Number(stage.plan?.statsAndCosts?.stats?.[node.id]?.outputRowCount)
    const sum = (value: (summary: OperatorSummary) => number) =>
        ran.reduce((total, summary) => total + value(summary), 0)
    const remote = node.name === 'RemoteSource' ? (node.descriptor.sourceFragmentIds?.match(/\d+/g) ?? []) : []
    const scan = isScan(node.name)
    const cpuMillis = sum(
        (summary) => millis(summary.addInputCpu) + millis(summary.getOutputCpu) + millis(summary.finishCpu)
    )
    const wallMillis = sum(
        (summary) => millis(summary.addInputWall) + millis(summary.getOutputWall) + millis(summary.finishWall)
    )
    const reportedReadMillis = sum((summary) => millis(summary.physicalInputReadTime))
    return {
        key: `${number}.${node.id}`,
        stage: number,
        id: node.id,
        name: node.name,
        descriptor: node.descriptor ?? {},
        details: node.details ?? [],
        sources: [...node.sources.map((id) => `${number}.${id}`), ...remote.map((id) => `stage:${id}`)],
        operators: ran.map((summary) => summary.operatorType),
        estimatedRows: Number.isFinite(estimate) ? estimate : undefined,
        inputRows: ran.length ? Math.max(...ran.map((summary) => summary.inputPositions)) : undefined,
        outputRows: last?.outputPositions,
        outputBytes: last ? bytes(last.outputDataSize) : undefined,
        cpuMillis,
        wallMillis,
        blockedMillis: sum((summary) => millis(summary.blockedWall)),
        peakMemoryBytes: sum((summary) => bytes(summary.peakUserMemoryReservation)),
        sourceRows: scan && ran.length ? sum((summary) => summary.physicalInputPositions) : undefined,
        sourceReadMillis: scan && ran.length ? Math.max(wallMillis - cpuMillis, reportedReadMillis) : undefined,
        networkBytes:
            remote.length && ran.length ? sum((summary) => bytes(summary.internalNetworkInputDataSize)) : undefined,
        pushdown: scan ? parsePushdown(node.descriptor ?? {}) : undefined,
    }
}

/** Joins the plan of a finished or running query with the statistics of the operators that ran it. */
export function buildProfile(info: QueryInfo, plan: QueryPlan): QueryProfile {
    const stats = info.queryStats
    const created = Date.parse(stats.createTime)
    const stages = (info.stages?.stages ?? [])
        .map((stage): StageProfile => {
            const summaries = stage.stageStats.operatorSummaries ?? []
            const operators = (plan[stage.stageId] ?? []).map((node) => operatorProfile(stage, node, summaries))
            const starts = stage.tasks
                .map((task) => Date.parse(task.stats.firstStartTime ?? ''))
                .filter(Number.isFinite)
            const ends = stage.tasks.map((task) => Date.parse(task.stats.lastEndTime ?? '')).filter(Number.isFinite)
            return {
                id: stageNumber(stage.stageId),
                state: stage.state,
                cpuMillis: millis(stage.stageStats.totalCpuTime),
                wallMillis: millis(stage.stageStats.totalScheduledTime),
                blockedMillis: millis(stage.stageStats.totalBlockedTime),
                peakMemoryBytes: bytes(stage.stageStats.peakUserMemoryReservation),
                outputRows: stage.stageStats.outputPositions,
                outputBytes: bytes(stage.stageStats.outputDataSize),
                startMillis: starts.length ? Math.min(...starts) - created : undefined,
                endMillis: ends.length ? Math.max(...ends) - created : undefined,
                tasks: stage.tasks.length,
                operators,
            }
        })
        .sort((left, right) => Number(left.id) - Number(right.id))
    // a remote source reads the root of another stage
    const roots = new Map(stages.map((stage) => [`stage:${stage.id}`, stage.operators[0]?.key]))
    for (const stage of stages) {
        for (const operator of stage.operators) {
            operator.sources = operator.sources
                .map((source) => roots.get(source) ?? source)
                .filter((source) => !source.startsWith('stage:'))
        }
    }
    const scans = stages.flatMap((stage) => stage.operators).filter((operator) => operator.sourceRows !== undefined)
    const profile: QueryProfile = {
        queryId: info.queryId,
        state: info.state,
        metrics: {
            elapsedMillis: millis(stats.elapsedTime),
            planningMillis: millis(stats.planningTime) + millis(stats.analysisTime),
            cpuMillis: millis(stats.totalCpuTime),
            peakMemoryBytes: bytes(stats.peakUserMemoryReservation),
            processedRows: stats.processedInputPositions,
            physicalBytes: bytes(stats.physicalInputDataSize),
            sourceReadMillis: millis(stats.physicalInputReadTime),
            networkBytes: bytes(stats.internalNetworkInputDataSize),
        },
        sourceRows: stats.physicalInputPositions,
        sourceBytes: bytes(stats.processedInputDataSize),
        queuedMillis: millis(stats.queuedTime),
        executionMillis: millis(stats.executionTime),
        // every table scan sends one statement to its source for each split, and JDBC tables have one split
        remoteQueries: scans.length,
        stages,
        dynamicFilters: (stats.dynamicFiltersStats?.dynamicFilterDomainStats ?? []).map((filter) => ({
            id: filter.dynamicFilterId,
            domain: filter.simplifiedDomain,
            collectionMillis: filter.collectionDuration ? millis(filter.collectionDuration) : undefined,
        })),
        findings: [],
    }
    profile.findings = findings(profile)
    return profile
}

const count = (value: number) => Math.round(value).toLocaleString('en-US')
const seconds = (value: number) => (value >= 1000 ? `${(value / 1000).toFixed(2)} s` : `${Math.round(value)} ms`)
const percent = (part: number, whole: number) => `${Math.round((part / whole) * 100)}%`
const megabytes = (value: number) =>
    value >= 2 ** 20 ? `${(value / 2 ** 20).toFixed(1)} MB` : `${(value / 2 ** 10).toFixed(1)} kB`
const label = (operator: OperatorProfile) =>
    operator.pushdown
        ? `${operator.name} of ${operator.pushdown.catalog}.${operator.pushdown.table}`
        : `${operator.name} (stage ${operator.stage})`

// An estimate this many times off the measured row count is reported. Below it, join order and
// join distribution rarely change.
const ESTIMATE_ERROR_FACTOR = 10

/**
 * What the measurements of one run say about where its time went and what would reduce it.
 * Every finding quotes the numbers it rests on, and nothing is reported without a measurement.
 */
export function findings(profile: QueryProfile): Finding[] {
    const result: Finding[] = []
    const operators = profile.stages.flatMap((stage) => stage.operators)
    const byKey = new Map(operators.map((operator) => [operator.key, operator]))
    const scans = operators.filter((operator) => operator.sourceRows !== undefined)
    const { metrics } = profile

    const waiting = [...scans].sort((left, right) => (right.sourceReadMillis ?? 0) - (left.sourceReadMillis ?? 0))[0]
    if (waiting?.sourceReadMillis && profile.executionMillis > 0) {
        result.push({
            kind: 'bottleneck',
            title: `Most time in a source: ${label(waiting)}`,
            evidence: `${seconds(waiting.sourceReadMillis)} in the source for ${count(waiting.sourceRows ?? 0)} rows, ${percent(Math.min(waiting.sourceReadMillis, profile.executionMillis), profile.executionMillis)} of the ${seconds(profile.executionMillis)} of execution.`,
            operator: waiting.key,
        })
    }
    const busiest = [...operators].sort((left, right) => right.cpuMillis - left.cpuMillis)[0]
    if (busiest?.cpuMillis && metrics.cpuMillis > 0) {
        result.push({
            kind: 'bottleneck',
            title: `Most CPU: ${label(busiest)}`,
            evidence: `${seconds(busiest.cpuMillis)} of ${seconds(metrics.cpuMillis)} CPU time (${percent(Math.min(busiest.cpuMillis, metrics.cpuMillis), metrics.cpuMillis)}).`,
            operator: busiest.key,
        })
    }
    if (metrics.planningMillis > profile.executionMillis && metrics.planningMillis > 0) {
        result.push({
            kind: 'bottleneck',
            title: 'Planning took longer than execution',
            evidence: `${seconds(metrics.planningMillis)} of analysis and planning, ${seconds(profile.executionMillis)} of execution.`,
            action: 'Planning reads table metadata and statistics from the sources. Set metadata.cache-ttl in the catalog so that they are read once and not for every query.',
        })
    }

    for (const scan of scans) {
        const pushdown = scan.pushdown
        const read = scan.sourceRows ?? 0
        const kept = scan.outputRows ?? 0
        if (pushdown?.residualFilter && !pushdown.predicate && read > kept) {
            result.push({
                kind: 'recommendation',
                title: `Filter runs in Trino: ${label(scan)}`,
                evidence: `${count(read)} rows were read from ${pushdown.catalog} and ${count(kept)} were kept by ${scan.descriptor.filterPredicate}.`,
                action: 'The source was not given this filter. Comparisons of a column with a constant (=, <, >, BETWEEN, IN) are pushed down; functions, casts of the column and LIKE often are not.',
                operator: scan.key,
            })
        }
        if (scan.estimatedRows === undefined && pushdown && !pushdown.remoteQuery) {
            result.push({
                kind: 'recommendation',
                title: `No row estimate: ${label(scan)}`,
                evidence: `Trino had no estimate for this scan, which returned ${count(kept)} rows. Without estimates, the order and the distribution of joins follow the query text and table sizes, not the cost.`,
                action:
                    pushdown.predicate || pushdown.residualFilter
                        ? 'The table has a filter and the connector gave no statistics about its columns. Collect statistics in the source if it supports them, or set the session property default_filter_factor_enabled=true so that filtered scans get an estimate.'
                        : 'Collect statistics in the source (ANALYZE), and keep statistics.enabled on in the catalog.',
                operator: scan.key,
            })
        }
    }

    const descendants = (operator: OperatorProfile, seen = new Set<string>()): OperatorProfile[] =>
        operator.sources.flatMap((key) => {
            const source = byKey.get(key)
            if (!source || seen.has(key)) return []
            seen.add(key)
            return [source, ...descendants(source, seen)]
        })
    // Estimates do not include dynamic filters, so a scan that a dynamic filter reduced is not a wrong estimate.
    const estimateError = (operator?: OperatorProfile) => {
        const { estimatedRows: estimated, outputRows: actual } = operator ?? {}
        if (!estimated || !actual || (operator?.pushdown?.dynamicFilter && actual < estimated)) return 1
        return Math.max(estimated / actual, actual / estimated)
    }

    for (const operator of operators) {
        const factor = estimateError(operator)
        // reported where the error starts, not again for every operator that inherits it
        if (
            factor >= ESTIMATE_ERROR_FACTOR &&
            !operator.sources.some((key) => estimateError(byKey.get(key)) >= ESTIMATE_ERROR_FACTOR)
        ) {
            result.push({
                kind: 'note',
                title: `Estimate off by ×${Math.round(factor)}: ${label(operator)}`,
                evidence: `${count(operator.estimatedRows ?? 0)} rows estimated, ${count(operator.outputRows ?? 0)} rows measured.`,
                operator: operator.key,
            })
        }
        if (!operator.name.endsWith('Join') || operator.sources.length !== 2) continue
        const [probe, build] = operator.sources.map((key) => byKey.get(key))
        const probeRows = probe?.outputRows
        const buildRows = build?.outputRows
        // A probe side is small when the keys of the build side filtered it in its source: that is the join
        // working as intended. Its size without the dynamic filter is what the scan was estimated at.
        const unfilteredProbeRows = Math.max(
            probeRows ?? 0,
            ...(probe ? [probe, ...descendants(probe)] : [])
                .filter((source) => source.pushdown?.dynamicFilter)
                .map((source) => source.estimatedRows ?? 0)
        )
        if (
            probeRows !== undefined &&
            buildRows !== undefined &&
            buildRows > unfilteredProbeRows &&
            operator.name !== 'CrossJoin'
        ) {
            const unknown = (probe?.estimatedRows ?? operator.estimatedRows) === undefined
            result.push({
                kind: 'recommendation',
                title: `Join builds its hash table on the larger side (stage ${operator.stage})`,
                evidence: `The build side delivered ${count(buildRows)} rows and the probe side ${count(probeRows)}. The hash table took ${megabytes(operator.peakMemoryBytes)}. With the sides swapped, the keys of the ${count(probeRows)} rows could filter the larger table in its source.`,
                action: unknown
                    ? 'Trino had no row estimate for the join, so it could not choose the smaller side. Give the smaller table statistics (see the scans without a row estimate), or set default_filter_factor_enabled=true.'
                    : 'The estimates were wrong for this join. Refresh the statistics in the source.',
                operator: operator.key,
            })
        }
    }

    // An aggregation that receives the rows of a join cannot be pushed down, but one written below the join can.
    // Reported only for the scan that the query spent most of its source time on: aggregating a table that
    // is cheap to read gains nothing.
    const aggregate = operators.find(
        (operator) => operator.name === 'Aggregate' && operator.descriptor.type !== 'PARTIAL'
    )
    if (aggregate?.outputRows !== undefined) {
        const below = descendants(aggregate)
        const largest = below
            .filter(
                (operator) => operator.pushdown && !operator.pushdown.aggregation && operator.sourceRows !== undefined
            )
            .sort((left, right) => (right.sourceRows ?? 0) - (left.sourceRows ?? 0))[0]
        if (
            largest &&
            largest === waiting &&
            below.some((operator) => operator.name.endsWith('Join')) &&
            (largest.sourceRows ?? 0) > aggregate.outputRows
        ) {
            result.push({
                kind: 'recommendation',
                title: `Aggregate ${largest.pushdown?.catalog}.${largest.pushdown?.table} before the join`,
                evidence: `${count(largest.sourceRows ?? 0)} rows were transferred from ${largest.pushdown?.catalog} to produce ${count(aggregate.outputRows)} groups. An aggregation above a join stays in Trino.`,
                action: 'If the join key determines the groups, aggregate that table by the join key in a subquery and join the result. The subquery is a single-table aggregation, which the connector pushes down. Sums and counts can be combined above the join; count(DISTINCT) cannot.',
                operator: largest.key,
            })
        }
    }

    if (metrics.physicalBytes === 0 && profile.sourceRows > 0) {
        result.push({
            kind: 'note',
            title: 'Bytes read from storage are not reported',
            evidence: `The connectors of this query read ${count(profile.sourceRows)} rows but report no bytes read: a JDBC driver does not expose what it received. The ${megabytes(profile.sourceBytes)} shown as input is the size of those rows in Trino.`,
        })
    }
    return result
}

export interface Comparison {
    label: string
    unit: 'ms' | 'bytes' | 'rows'
    before: number
    after: number
    // negative when the later run used less
    change?: number
}

/** Each measurement of two runs next to each other, with the relative change. */
export function compareRuns(before: RunMetrics, after: RunMetrics): Comparison[] {
    const rows: [string, keyof RunMetrics, Comparison['unit']][] = [
        ['Elapsed time', 'elapsedMillis', 'ms'],
        ['Planning time', 'planningMillis', 'ms'],
        ['CPU time', 'cpuMillis', 'ms'],
        ['Read time reported by connectors', 'sourceReadMillis', 'ms'],
        ['Peak memory', 'peakMemoryBytes', 'bytes'],
        ['Input rows of all stages', 'processedRows', 'rows'],
        ['Bytes scanned, where connectors report them', 'physicalBytes', 'bytes'],
        ['Data sent between stages', 'networkBytes', 'bytes'],
    ]
    return rows.map(([label, key, unit]) => ({
        label,
        unit,
        before: before[key],
        after: after[key],
        // in whole percent, so that a difference too small to show is no change
        change: before[key] > 0 ? Math.round(((after[key] - before[key]) / before[key]) * 100) / 100 : undefined,
    }))
}

/** Statements that differ only in white space are the same statement in the history. */
export const sameStatement = (left: string, right: string) =>
    left.replace(/\s+/g, ' ').trim() === right.replace(/\s+/g, ' ').trim()
