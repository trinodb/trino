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
import { ReactNode, useEffect, useMemo, useState } from 'react'
import {
    Alert,
    Box,
    Button,
    Chip,
    LinearProgress,
    MenuItem,
    Select,
    Stack,
    Table,
    TableBody,
    TableCell,
    TableHead,
    TableRow,
    ToggleButton,
    ToggleButtonGroup,
    Tooltip,
    Typography,
    useTheme,
} from '@mui/material'
import Dagre from '@dagrejs/dagre'
import {
    Controls,
    type Edge,
    Handle,
    type Node,
    type NodeProps,
    Position,
    ReactFlow,
    type ReactFlowInstance,
} from '@xyflow/react'
import '@xyflow/react/dist/style.css'
import { api } from '../api/base'
import { formatCount, formatDataSize, formatDuration, formatShortDateTime } from '../utils/utils'
import {
    buildProfile,
    compareRuns,
    Finding,
    metricsOfStatement,
    OperatorProfile,
    QueryInfo,
    QueryPlan,
    QueryProfile,
    RunMetrics,
    sameStatement,
} from './profile'
import { HistoryEntry, Run, useWorkbenchStore } from './store'

const rows = (value?: number) =>
    value === undefined ? '–' : value < 1000 ? String(Math.round(value)) : formatCount(value)
const time = (value?: number) => (value === undefined ? '–' : value < 1 ? '<1ms' : formatDuration(value))
const size = (value?: number) => (value === undefined ? '–' : formatDataSize(value))

/** Reads the query information and the plan of a query from the coordinator. */
async function loadProfile(queryId: string): Promise<QueryProfile> {
    const [info, plan] = await Promise.all([
        api.get<QueryInfo>(`api/query/${queryId}`),
        api.get<QueryPlan>(`api/query/${queryId}/plan`),
    ])
    if (info.status !== 200 || !info.data) {
        throw new Error(
            info.status === 410
                ? 'The coordinator no longer keeps this query. The measurements saved with the history entry are still shown under Compare.'
                : `The coordinator answered ${info.status ?? 'nothing'}: ${info.message}`
        )
    }
    return buildProfile(info.data, plan.data ?? {})
}

// ponytail: profiles of finished queries are kept for the page's lifetime, a handful per session
const finished = new Map<string, QueryProfile>()

// the share of the busiest operator's time that an operator took, for the heat color of the graph
const cost = (operator: OperatorProfile) => operator.cpuMillis + (operator.sourceReadMillis ?? 0)

const pushdownChips = (operator: OperatorProfile): [string, 'success' | 'warning' | 'default', string][] => {
    const pushdown = operator.pushdown
    if (!pushdown) return []
    const chips: [string, 'success' | 'warning' | 'default', string][] = []
    if (pushdown.aggregation) chips.push(['aggregation', 'success', 'The source computes the aggregation'])
    if (pushdown.join) chips.push(['join', 'success', 'The source computes the join'])
    if (pushdown.predicate) chips.push(['filter', 'success', 'The source applies a filter'])
    if (pushdown.residualFilter) {
        chips.push([
            pushdown.predicate ? 'filter also in Trino' : 'filter in Trino',
            pushdown.predicate ? 'default' : 'warning',
            pushdown.predicate
                ? 'The source applies the filter and Trino checks it again, because the source may compare text differently'
                : 'The source returns all rows and Trino filters them',
        ])
    }
    if (pushdown.topN) chips.push(['top-N', 'success', 'The source sorts and returns only the first rows'])
    else if (pushdown.limit !== undefined)
        chips.push([`limit ${pushdown.limit}`, 'success', 'The source returns at most this many rows'])
    if (pushdown.dynamicFilter)
        chips.push(['dynamic filter', 'default', 'The keys of the other side of a join filter this scan'])
    chips.push([`${pushdown.columns} columns`, 'default', 'Only these columns are requested from the source'])
    return chips
}

type OperatorNodeData = { operator: OperatorProfile; heat: number; selected: boolean }

const NODE_WIDTH = 250
const NODE_HEIGHT = 96

const OperatorNode = ({ data }: NodeProps<Node<OperatorNodeData>>) => {
    const { operator, heat, selected } = data
    const theme = useTheme()
    const off =
        operator.estimatedRows !== undefined && operator.outputRows
            ? Math.max(
                  operator.estimatedRows / operator.outputRows,
                  operator.outputRows / Math.max(operator.estimatedRows, 1)
              )
            : 1
    return (
        <Box
            sx={{
                width: NODE_WIDTH,
                height: NODE_HEIGHT,
                boxSizing: 'border-box',
                px: 1,
                py: 0.5,
                border: selected ? 2 : 1,
                borderColor: selected ? 'primary.main' : 'divider',
                borderLeft: 6,
                borderLeftColor: `color-mix(in srgb, ${theme.palette.error.main} ${Math.round(heat * 100)}%, ${theme.palette.divider})`,
                borderRadius: 1,
                bgcolor: 'background.paper',
                color: 'text.primary',
                fontSize: 11,
                overflow: 'hidden',
            }}
        >
            <Handle type="target" position={Position.Bottom} style={{ visibility: 'hidden' }} />
            <Handle type="source" position={Position.Top} style={{ visibility: 'hidden' }} />
            <Box
                sx={{
                    fontWeight: 700,
                    fontSize: 12,
                    whiteSpace: 'nowrap',
                    overflow: 'hidden',
                    textOverflow: 'ellipsis',
                }}
            >
                {operator.name}
                <Box component="span" sx={{ fontWeight: 400, color: 'text.secondary' }}>
                    {operator.pushdown
                        ? ` ${operator.pushdown.catalog}.${operator.pushdown.table}`
                        : ` · stage ${operator.stage}`}
                </Box>
            </Box>
            <Box sx={{ color: off >= 10 ? 'warning.main' : 'text.secondary' }}>
                rows: {operator.estimatedRows === undefined ? 'no estimate' : `~${rows(operator.estimatedRows)}`} →{' '}
                {rows(operator.outputRows)}
            </Box>
            <Box sx={{ color: 'text.secondary' }}>
                CPU {time(operator.cpuMillis)}
                {operator.sourceReadMillis !== undefined && ` · source ${time(operator.sourceReadMillis)}`}
                {operator.peakMemoryBytes > 0 && ` · ${size(operator.peakMemoryBytes)}`}
            </Box>
            <Stack direction="row" spacing={0.25} sx={{ mt: 0.25, overflow: 'hidden' }}>
                {pushdownChips(operator)
                    .slice(0, 3)
                    .map(([text, color]) => (
                        <Chip
                            key={text}
                            size="small"
                            color={color}
                            variant="outlined"
                            label={text}
                            sx={{ height: 16, fontSize: 10 }}
                        />
                    ))}
            </Stack>
        </Box>
    )
}

const nodeTypes = { operator: OperatorNode }

/** Places the operators top down, the output first, with the operators they read below them. */
function layout(profile: QueryProfile): {
    positions: Map<string, { x: number; y: number }>
    edges: [string, string][]
} {
    const graph = new Dagre.graphlib.Graph().setDefaultEdgeLabel(() => ({}))
    graph.setGraph({ rankdir: 'TB', nodesep: 30, ranksep: 46 })
    const operators = profile.stages.flatMap((stage) => stage.operators)
    const keys = new Set(operators.map((operator) => operator.key))
    const edges: [string, string][] = []
    for (const operator of operators) {
        graph.setNode(operator.key, { width: NODE_WIDTH, height: NODE_HEIGHT })
        for (const source of operator.sources) {
            if (!keys.has(source)) continue
            graph.setEdge(operator.key, source)
            edges.push([source, operator.key])
        }
    }
    Dagre.layout(graph)
    return {
        positions: new Map(
            operators.map((operator) => [
                operator.key,
                { x: graph.node(operator.key).x - NODE_WIDTH / 2, y: graph.node(operator.key).y - NODE_HEIGHT / 2 },
            ])
        ),
        edges,
    }
}

const Graph = ({
    profile,
    selected,
    onSelect,
}: {
    profile: QueryProfile
    selected?: string
    onSelect: (key: string) => void
}) => {
    const theme = useTheme()
    const [flow, setFlow] = useState<ReactFlowInstance<Node<OperatorNodeData>>>()
    // A plan is a long chain that is unreadable when it is fitted whole. The view opens on the operator
    // that cost most and moves to the operator that is selected, from a finding or from the table.
    const costly = useMemo(
        () =>
            profile.stages
                .flatMap((stage) => stage.operators)
                .sort((left, right) => cost(right) - cost(left))
                .slice(0, 1)
                .map((operator) => ({ id: operator.key })),
        [profile]
    )
    useEffect(() => {
        flow?.fitView({ nodes: selected ? [{ id: selected }] : costly, minZoom: 0.5, maxZoom: 1, duration: 300 })
    }, [flow, selected, costly])
    // the layout does not depend on the selection, so selecting a node does not compute it again
    const placed = useMemo(() => layout(profile), [profile])
    const { nodes, edges } = useMemo(() => {
        const operators = profile.stages.flatMap((stage) => stage.operators)
        const byKey = new Map(operators.map((operator) => [operator.key, operator]))
        const hottest = Math.max(1, ...operators.map(cost))
        return {
            nodes: operators.map((operator): Node<OperatorNodeData> => ({
                id: operator.key,
                type: 'operator',
                position: placed.positions.get(operator.key) ?? { x: 0, y: 0 },
                data: { operator, heat: cost(operator) / hottest, selected: operator.key === selected },
                draggable: false,
            })),
            edges: placed.edges.map(([source, target]): Edge => {
                const from = byKey.get(source)
                const crossesStages = from?.stage !== byKey.get(target)?.stage
                return {
                    id: `${source}-${target}`,
                    source,
                    target,
                    label:
                        from?.outputRows === undefined
                            ? undefined
                            : `${rows(from.outputRows)} rows${crossesStages ? ` · ${size(from.outputBytes)}` : ''}`,
                    animated: crossesStages,
                    style: crossesStages ? { strokeDasharray: '6 3' } : undefined,
                }
            }),
        }
    }, [profile, placed, selected])
    return (
        <Box sx={{ flex: 1, minHeight: 240, minWidth: 0 }} aria-label="Execution plan graph">
            <ReactFlow
                nodes={nodes}
                edges={edges}
                nodeTypes={nodeTypes}
                colorMode={theme.palette.mode}
                nodesConnectable={false}
                onNodeClick={(_, node) => onSelect(node.id)}
                onInit={setFlow}
                minZoom={0.1}
                proOptions={{ hideAttribution: true }}
            >
                <Controls showInteractive={false} />
            </ReactFlow>
        </Box>
    )
}

const Details = ({ operator }: { operator: OperatorProfile }) => {
    const items: [string, string][] = [
        ['Estimated rows', operator.estimatedRows === undefined ? 'no estimate' : rows(operator.estimatedRows)],
        ['Rows out', rows(operator.outputRows)],
        ['Rows in', rows(operator.inputRows)],
        ['Data out', size(operator.outputBytes)],
        ['CPU time', time(operator.cpuMillis)],
        ['Time on a thread', time(operator.wallMillis)],
        ['Blocked', time(operator.blockedMillis)],
        ['Peak memory', size(operator.peakMemoryBytes)],
    ]
    if (operator.sourceRows !== undefined) {
        items.push(
            ['Rows read from the source', rows(operator.sourceRows)],
            ['Time in the source', time(operator.sourceReadMillis)]
        )
    }
    if (operator.networkBytes !== undefined) items.push(['Received from the other stage', size(operator.networkBytes)])
    return (
        <Box
            sx={{
                width: 320,
                flexShrink: 0,
                borderLeft: 1,
                borderColor: 'divider',
                p: 1,
                overflow: 'auto',
                fontSize: 12,
            }}
        >
            <Typography variant="subtitle2">
                {operator.name} · stage {operator.stage}
            </Typography>
            <Stack direction="row" sx={{ flexWrap: 'wrap', gap: 0.5, my: 0.5 }}>
                {pushdownChips(operator).map(([text, color, title]) => (
                    <Tooltip key={text} title={title}>
                        <Chip size="small" color={color} variant="outlined" label={text} />
                    </Tooltip>
                ))}
            </Stack>
            {items.map(([name, value]) => (
                <Stack
                    key={name}
                    direction="row"
                    sx={{ justifyContent: 'space-between', borderBottom: 1, borderColor: 'divider' }}
                >
                    <Box sx={{ color: 'text.secondary' }}>{name}</Box>
                    <Box sx={{ fontFamily: 'monospace' }}>{value}</Box>
                </Stack>
            ))}
            {operator.operators.length > 0 && (
                <Box sx={{ color: 'text.secondary', mt: 0.5 }}>
                    Operators: {[...new Set(operator.operators)].join(', ')}
                </Box>
            )}
            <Box component="pre" sx={{ m: 0, mt: 1, fontSize: 11, whiteSpace: 'pre-wrap', wordBreak: 'break-word' }}>
                {[
                    operator.pushdown?.remoteQuery && `Sent to the source:\n${operator.pushdown.remoteQuery}\n`,
                    ...Object.entries(operator.descriptor)
                        .filter(([, value]) => value !== '' && value !== '[]')
                        .map(([key, value]) => `${key}: ${value}`),
                    ...operator.details,
                ]
                    .filter(Boolean)
                    .join('\n')}
            </Box>
        </Box>
    )
}

const Bar = ({
    label,
    start,
    end,
    total,
    color,
    detail,
}: {
    label: string
    start: number
    end: number
    total: number
    color: string
    detail: string
}) => (
    <Stack direction="row" spacing={1} sx={{ alignItems: 'center', fontSize: 12, py: 0.25 }}>
        <Box sx={{ width: 90, flexShrink: 0 }}>{label}</Box>
        <Box sx={{ position: 'relative', flex: 1, height: 14, bgcolor: 'action.hover', borderRadius: 0.5 }}>
            <Tooltip title={`${time(start)} to ${time(end)}`}>
                <Box
                    sx={{
                        position: 'absolute',
                        left: `${(start / total) * 100}%`,
                        width: `${Math.max(((end - start) / total) * 100, 0.5)}%`,
                        top: 0,
                        bottom: 0,
                        bgcolor: color,
                        borderRadius: 0.5,
                    }}
                />
            </Tooltip>
        </Box>
        <Box sx={{ width: 330, flexShrink: 0, color: 'text.secondary', fontFamily: 'monospace', fontSize: 11 }}>
            {detail}
        </Box>
    </Stack>
)

/** When each phase and each stage of the query ran, on the time axis of the whole query. */
export const Timeline = ({ profile }: { profile: QueryProfile }) => {
    const { metrics, queuedMillis } = profile
    const total = Math.max(metrics.elapsedMillis, 1)
    const planned = queuedMillis + metrics.planningMillis
    return (
        <Box sx={{ p: 1.5, overflow: 'auto', flex: 1, minHeight: 0 }}>
            <Bar
                label="Queued"
                start={0}
                end={queuedMillis}
                total={total}
                color="text.disabled"
                detail={time(queuedMillis)}
            />
            <Bar
                label="Planning"
                start={queuedMillis}
                end={planned}
                total={total}
                color="info.main"
                detail={`${time(metrics.planningMillis)} analysis and planning`}
            />
            <Bar
                label="Execution"
                start={total - profile.executionMillis}
                end={total}
                total={total}
                color="success.main"
                detail={time(profile.executionMillis)}
            />
            {profile.stages.map((stage) => (
                <Bar
                    key={stage.id}
                    label={`Stage ${stage.id}`}
                    start={Math.max(stage.startMillis ?? 0, 0)}
                    end={Math.min(stage.endMillis ?? stage.startMillis ?? 0, total)}
                    total={total}
                    color="primary.main"
                    detail={`CPU ${time(stage.cpuMillis)} · ${size(stage.peakMemoryBytes)} · out ${rows(stage.outputRows)} rows, ${size(stage.outputBytes)}`}
                />
            ))}
            <Typography variant="caption" color="text.secondary">
                A stage bar runs from the start of its first driver to the end of its last one. A stage that waits for a
                source or for another stage is on the timeline for that time without using CPU.
            </Typography>
        </Box>
    )
}

const cellSx = { py: 0.25, px: 1, fontSize: 12, whiteSpace: 'nowrap' }

/** Every operator with its estimate next to what was measured, the most expensive first. */
export const OperatorTable = ({ profile, onSelect }: { profile: QueryProfile; onSelect?: (key: string) => void }) => {
    const operators = profile.stages.flatMap((stage) => stage.operators).sort((left, right) => cost(right) - cost(left))
    return (
        <Box sx={{ overflow: 'auto', flex: 1, minHeight: 0 }}>
            <Table size="small" stickyHeader>
                <TableHead>
                    <TableRow>
                        {[
                            'Stage',
                            'Operator',
                            'Estimated rows',
                            'Actual rows',
                            'CPU',
                            'On a thread',
                            'Blocked',
                            'Peak memory',
                            'Source rows',
                            'Time in source',
                            'Pushed down',
                        ].map((name) => (
                            <TableCell key={name} sx={cellSx}>
                                {name}
                            </TableCell>
                        ))}
                    </TableRow>
                </TableHead>
                <TableBody>
                    {operators.map((operator) => (
                        <TableRow
                            key={operator.key}
                            hover
                            onClick={() => onSelect?.(operator.key)}
                            sx={{ cursor: onSelect ? 'pointer' : undefined }}
                        >
                            <TableCell sx={cellSx}>{operator.stage}</TableCell>
                            <TableCell sx={cellSx}>
                                {operator.name}
                                {operator.pushdown && ` ${operator.pushdown.catalog}.${operator.pushdown.table}`}
                            </TableCell>
                            <TableCell sx={cellSx}>
                                {operator.estimatedRows === undefined ? 'no estimate' : rows(operator.estimatedRows)}
                            </TableCell>
                            <TableCell sx={cellSx}>{rows(operator.outputRows)}</TableCell>
                            <TableCell sx={cellSx}>{time(operator.cpuMillis)}</TableCell>
                            <TableCell sx={cellSx}>{time(operator.wallMillis)}</TableCell>
                            <TableCell sx={cellSx}>{time(operator.blockedMillis)}</TableCell>
                            <TableCell sx={cellSx}>{size(operator.peakMemoryBytes)}</TableCell>
                            <TableCell sx={cellSx}>{rows(operator.sourceRows)}</TableCell>
                            <TableCell sx={cellSx}>{time(operator.sourceReadMillis)}</TableCell>
                            <TableCell sx={cellSx}>
                                {pushdownChips(operator)
                                    .map(([text]) => text)
                                    .join(', ')}
                            </TableCell>
                        </TableRow>
                    ))}
                </TableBody>
            </Table>
        </Box>
    )
}

const SEVERITY = { bottleneck: 'error', recommendation: 'warning', note: 'info' } as const

export const Findings = ({ findings, onSelect }: { findings: Finding[]; onSelect?: (key: string) => void }) => (
    <Box sx={{ p: 1, overflow: 'auto', flex: 1, minHeight: 0 }}>
        {findings.length === 0 && (
            <Typography variant="body2" color="text.secondary">
                Nothing stands out in the measurements of this run.
            </Typography>
        )}
        {findings.map((finding) => (
            <Alert
                key={finding.title}
                severity={SEVERITY[finding.kind]}
                sx={{ mb: 0.5, py: 0, '& .MuiAlert-message': { fontSize: 12 } }}
                action={
                    finding.operator &&
                    onSelect && (
                        <Button size="small" color="inherit" onClick={() => onSelect(finding.operator as string)}>
                            Show
                        </Button>
                    )
                }
            >
                <Box sx={{ fontWeight: 700 }}>{finding.title}</Box>
                <Box>{finding.evidence}</Box>
                {finding.action && <Box sx={{ mt: 0.25 }}>{finding.action}</Box>}
            </Alert>
        ))}
    </Box>
)

const formatters = { ms: time, bytes: size, rows }

/** The measurements of this run next to those of an earlier run from the history. */
export const Comparison = ({
    current,
    sql,
    queryId,
    history,
}: {
    current: RunMetrics
    sql: string
    // the run on screen, which is not offered as its own baseline
    queryId?: string
    history: HistoryEntry[]
}) => {
    const candidates = history.filter(
        (entry) => entry.metrics && entry.status === 'finished' && entry.queryId !== queryId
    )
    const [chosen, setChosen] = useState<string>()
    // by default the previous run of the same statement, or else the previous run of any statement
    const baseline =
        candidates.find((entry) => entry.id === chosen) ??
        candidates.find((entry) => sameStatement(entry.sql, sql)) ??
        candidates[0]
    if (!baseline?.metrics) {
        return (
            <Typography variant="body2" color="text.secondary" sx={{ p: 1.5 }}>
                Run the statement again, or run another one, to compare two runs. Each finished run keeps its
                measurements in the history.
            </Typography>
        )
    }
    return (
        <Box sx={{ p: 1, overflow: 'auto', flex: 1, minHeight: 0 }}>
            <Stack direction="row" spacing={1} sx={{ alignItems: 'center', mb: 0.5 }}>
                <Typography variant="body2">Compared with</Typography>
                <Select
                    size="small"
                    value={baseline.id}
                    onChange={(event) => setChosen(event.target.value)}
                    inputProps={{ 'aria-label': 'Run to compare with' }}
                    sx={{ fontSize: 12, maxWidth: 560 }}
                >
                    {candidates.map((entry) => (
                        <MenuItem key={entry.id} value={entry.id} sx={{ fontSize: 12 }}>
                            {formatShortDateTime(new Date(entry.startedAt))} · {time(entry.elapsedMillis)} ·{' '}
                            {entry.sql.replace(/\s+/g, ' ').slice(0, 70)}
                        </MenuItem>
                    ))}
                </Select>
                {!sameStatement(baseline.sql, sql) && (
                    <Chip
                        size="small"
                        variant="outlined"
                        color="warning"
                        label="different statement: check that the results are the same"
                    />
                )}
            </Stack>
            <Table size="small" sx={{ maxWidth: 640 }}>
                <TableHead>
                    <TableRow>
                        {['', 'Earlier run', 'This run', 'Change'].map((name) => (
                            <TableCell key={name} sx={cellSx}>
                                {name}
                            </TableCell>
                        ))}
                    </TableRow>
                </TableHead>
                <TableBody>
                    {compareRuns(baseline.metrics, current).map((row) => (
                        <TableRow key={row.label}>
                            <TableCell sx={cellSx}>{row.label}</TableCell>
                            <TableCell sx={cellSx}>{formatters[row.unit](row.before)}</TableCell>
                            <TableCell sx={cellSx}>{formatters[row.unit](row.after)}</TableCell>
                            <TableCell
                                sx={{
                                    ...cellSx,
                                    color: !row.change
                                        ? 'text.secondary'
                                        : row.change < 0
                                          ? 'success.main'
                                          : 'error.main',
                                }}
                            >
                                {row.change === undefined
                                    ? '–'
                                    : `${row.change > 0 ? '+' : ''}${Math.round(row.change * 100)}%`}
                            </TableCell>
                        </TableRow>
                    ))}
                </TableBody>
            </Table>
            <Typography variant="caption" color="text.secondary">
                One run each: times vary between runs, so repeat both before trusting a small difference. Rows and data
                read do not vary.
            </Typography>
        </Box>
    )
}

type View = 'graph' | 'timeline' | 'operators' | 'compare'

const Tile = ({ label, value, title }: { label: string; value: ReactNode; title?: string }) => (
    <Tooltip title={title ?? ''}>
        <Box sx={{ px: 1.5, borderRight: 1, borderColor: 'divider' }}>
            <Typography variant="caption" color="text.secondary" sx={{ display: 'block', lineHeight: 1.2 }}>
                {label}
            </Typography>
            <Typography variant="body2" sx={{ fontFamily: 'monospace' }}>
                {value}
            </Typography>
        </Box>
    </Tooltip>
)

/** What the last query of a tab cost and where: plan graph, timeline, operators, findings and comparison with earlier runs. */
export const ProfilePanel = ({ run }: { run?: Run }) => {
    const history = useWorkbenchStore((state) => state.history)
    const [view, setView] = useState<View>('graph')
    const [selected, setSelected] = useState<string>()
    const [state, setState] = useState<{ queryId?: string; profile?: QueryProfile; error?: string; loading: boolean }>({
        loading: false,
    })
    const queryId = run?.queryId
    const done = run?.status !== 'running'

    const load = (id: string) => {
        setState((current) => ({
            queryId: id,
            profile: current.queryId === id ? current.profile : undefined,
            loading: true,
        }))
        loadProfile(id).then(
            (profile) => {
                if (done) finished.set(id, profile)
                setState((current) => (current.queryId === id ? { queryId: id, profile, loading: false } : current))
            },
            (error: Error) =>
                setState((current) =>
                    current.queryId === id ? { queryId: id, error: error.message, loading: false } : current
                )
        )
    }

    // the statistics are final once the query ended: read them then, and again only on request
    useEffect(() => {
        if (!queryId) return
        const cached = finished.get(queryId)
        if (cached) setState({ queryId, profile: cached, loading: false })
        else load(queryId)
        setSelected(undefined)
        // eslint-disable-next-line react-hooks/exhaustive-deps
    }, [queryId, done])

    if (!run || !queryId) {
        return (
            <Typography variant="body2" color="text.secondary" sx={{ p: 2 }}>
                Run a query to see where its time went: the plan with measured rows, CPU, memory and waits per operator,
                what was pushed down to each source, and how the run compares with earlier ones.
            </Typography>
        )
    }
    const profile = state.queryId === queryId ? state.profile : undefined
    const metrics = profile?.metrics
    // compared as the client protocol reported them, which is what the history keeps of earlier runs
    const reported = run.stats ? metricsOfStatement(run.stats) : metrics
    const operator = profile?.stages.flatMap((stage) => stage.operators).find((item) => item.key === selected)
    const select = (key: string) => {
        setSelected(key)
        setView('graph')
    }
    return (
        <Box sx={{ display: 'flex', flexDirection: 'column', flex: 1, minHeight: 0 }}>
            <Stack direction="row" sx={{ alignItems: 'center', py: 0.5, flexShrink: 0, overflowX: 'auto' }}>
                {profile && metrics && (
                    <>
                        <Tile label="Elapsed" value={time(metrics.elapsedMillis)} />
                        <Tile
                            label="Planning"
                            value={time(metrics.planningMillis)}
                            title="Analysis and planning, which read metadata and statistics from the sources"
                        />
                        <Tile label="CPU" value={time(metrics.cpuMillis)} />
                        <Tile label="Peak memory" value={size(metrics.peakMemoryBytes)} />
                        <Tile label="Rows from sources" value={rows(profile.sourceRows)} />
                        <Tile
                            label="Data from sources"
                            value={size(profile.sourceBytes)}
                            title={
                                metrics.physicalBytes > 0
                                    ? `${size(metrics.physicalBytes)} read from storage`
                                    : 'Size of the rows in Trino. The connectors of this query do not report the bytes they read.'
                            }
                        />
                        <Tile
                            label="Reported read time"
                            value={time(metrics.sourceReadMillis)}
                            title="Read time the connectors report. It can be far less than the time a scan spent in its source, which the operators show."
                        />
                        <Tile
                            label="Between stages"
                            value={size(metrics.networkBytes)}
                            title="Data sent from one stage to another"
                        />
                        {profile && (
                            <Tile
                                label="Remote queries"
                                value={profile.remoteQueries}
                                title="Statements sent to sources by table scans"
                            />
                        )}
                    </>
                )}
                <Box sx={{ flexGrow: 1 }} />
                <ToggleButtonGroup
                    size="small"
                    exclusive
                    value={view}
                    onChange={(_, value: View | null) => value && setView(value)}
                    sx={{ mx: 1 }}
                >
                    {(['graph', 'timeline', 'operators', 'compare'] as const).map((name) => (
                        <ToggleButton key={name} value={name} sx={{ py: 0, textTransform: 'none' }}>
                            {name[0].toUpperCase() + name.slice(1)}
                        </ToggleButton>
                    ))}
                </ToggleButtonGroup>
                <Button size="small" onClick={() => load(queryId)} disabled={state.loading} sx={{ mr: 1 }}>
                    Refresh
                </Button>
            </Stack>
            {state.loading && <LinearProgress sx={{ flexShrink: 0 }} />}
            {state.error && view !== 'compare' && (
                <Alert severity="info" sx={{ m: 1 }}>
                    {state.error}
                </Alert>
            )}
            {view === 'compare' && reported && (
                <Comparison current={reported} sql={run.sql} queryId={queryId} history={history} />
            )}
            {profile && view === 'graph' && (
                <Box sx={{ display: 'flex', flex: 1, minHeight: 0 }}>
                    <Box sx={{ width: 380, flexShrink: 0, display: 'flex', borderRight: 1, borderColor: 'divider' }}>
                        <Findings findings={profile.findings} onSelect={select} />
                    </Box>
                    <Graph profile={profile} selected={selected} onSelect={setSelected} />
                    {operator && <Details operator={operator} />}
                </Box>
            )}
            {profile && view === 'timeline' && <Timeline profile={profile} />}
            {profile && view === 'operators' && <OperatorTable profile={profile} onSelect={select} />}
        </Box>
    )
}
