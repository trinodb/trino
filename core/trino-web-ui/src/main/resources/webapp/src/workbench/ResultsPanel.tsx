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
import { ReactNode } from 'react'
import {
    Alert,
    Box,
    Button,
    Chip,
    IconButton,
    LinearProgress,
    Link,
    Stack,
    Tab,
    Tabs,
    Tooltip,
    Typography,
} from '@mui/material'
import BlockIcon from '@mui/icons-material/Block'
import CheckCircleOutlineIcon from '@mui/icons-material/CheckCircleOutlined'
import CloudOffIcon from '@mui/icons-material/CloudOff'
import ErrorOutlineIcon from '@mui/icons-material/ErrorOutlineOutlined'
import FullscreenIcon from '@mui/icons-material/Fullscreen'
import FullscreenExitIcon from '@mui/icons-material/FullscreenExit'
import HourglassEmptyIcon from '@mui/icons-material/HourglassEmpty'
import KeyboardArrowDownIcon from '@mui/icons-material/KeyboardArrowDown'
import KeyboardArrowUpIcon from '@mui/icons-material/KeyboardArrowUp'
import TableRowsOutlinedIcon from '@mui/icons-material/TableRowsOutlined'
import { formatCount, formatDataSize, formatDuration } from '../utils/utils'
import { PlanView } from './PlanView'
import { ProfilePanel } from './ProfileView'
import { rowsText } from './sql'
import { StatementStats } from './statementClient'
import { ResultGrid } from './ResultGrid'
import { PlanState, Preferences, Run, RunStatus } from './store'

const STATUS_COLOR: Record<RunStatus, 'info' | 'success' | 'error' | 'warning'> = {
    running: 'info',
    finished: 'success',
    failed: 'error',
    canceled: 'warning',
}

export type ResultsTab = 'results' | 'statistics' | 'errors' | 'plan' | 'profile'

interface ResultsPanelProps {
    run?: Run
    plan?: PlanState
    pageSize: number
    tab: ResultsTab
    onTabChange: (tab: ResultsTab) => void
    mode: Preferences['resultsMode']
    onModeChange: (mode: Preferences['resultsMode']) => void
    onExplain: () => void
}

const Pre = ({ children }: { children: string }) => (
    <Box
        component="pre"
        sx={{ m: 0, p: 1.5, fontSize: 12, overflow: 'auto', whiteSpace: 'pre', flex: 1, minHeight: 0 }}
    >
        {children}
    </Box>
)

interface StateProps {
    icon: ReactNode
    title: string
    detail?: string
    action?: ReactNode
}

// every state without a grid (nothing run, running, failed, canceled, empty) is shown the same way
const State = ({ icon, title, detail, action }: StateProps) => (
    <Stack spacing={0.5} sx={{ p: 2, alignItems: 'flex-start', overflow: 'auto' }}>
        <Stack direction="row" spacing={1} sx={{ alignItems: 'center' }}>
            {icon}
            <Typography variant="body2" sx={{ fontWeight: 600 }}>
                {title}
            </Typography>
        </Stack>
        {detail && (
            <Typography variant="body2" color="text.secondary" sx={{ whiteSpace: 'pre-wrap', pl: 3.5 }}>
                {detail}
            </Typography>
        )}
        {action && <Box sx={{ pl: 3 }}>{action}</Box>}
    </Stack>
)

// Connectors that read through a driver, such as the JDBC ones, cannot tell how many bytes they read and
// report 0. Showing that as "0B scanned" for a query that read rows would be wrong. The processed bytes of
// the client protocol are no substitute: they are the scanned bytes plus the bytes sent between stages.
const reportsScannedBytes = (stats: StatementStats) => stats.physicalInputBytes > 0 || stats.processedRows === 0
const scannedText = (stats: StatementStats) =>
    reportsScannedBytes(stats) ? formatDataSize(stats.physicalInputBytes) : 'not reported by the connector'

// links to the query in the cluster monitoring UI, which shares this page's origin and session
const queryLink = (queryId: string, tab = '') => `./#/queries/${queryId}${tab}`

export const ResultsPanel = ({
    run,
    plan,
    pageSize,
    tab,
    onTabChange,
    mode,
    onModeChange,
    onExplain,
}: ResultsPanelProps) => {
    const stats = run?.stats
    const elapsed = stats?.elapsedTimeMillis ?? run?.elapsedMillis
    const running = run?.status === 'running'

    // once fetching has stopped, the last state the server reported may be stale (for example
    // RUNNING for a query canceled at the row limit), so only a terminal server state is shown
    const serverState = stats?.state
    const statusLabel =
        serverState && (running || serverState === 'FINISHED' || serverState === 'FAILED')
            ? serverState
            : (run?.status.toUpperCase() ?? '')

    const iconSx = { fontSize: 20 }

    const results = () => {
        if (!run) {
            return (
                <State
                    icon={<TableRowsOutlinedIcon sx={iconSx} color="disabled" />}
                    title="No results yet"
                    detail="Run a query with Ctrl+Enter or Cmd+Enter. With a selection, only the selected statement runs."
                />
            )
        }
        if (run.columns?.length && run.rowCount > 0) {
            // the key resets sorting, filtering and scrolling when a new query starts
            return (
                <ResultGrid
                    key={run.startedAt}
                    columns={run.columns}
                    rows={run.rows}
                    rowCount={run.rowCount}
                    pageSize={pageSize}
                />
            )
        }
        if (running) {
            return (
                <State
                    icon={<HourglassEmptyIcon sx={iconSx} color="info" />}
                    title={stats?.queued ? 'Queued' : 'Running'}
                    detail="Rows appear here as soon as the first page of results arrives."
                />
            )
        }
        if (run.connectionLost) {
            return (
                <State
                    icon={<CloudOffIcon sx={iconSx} color="error" />}
                    title="Connection failed"
                    detail={run.error?.message}
                />
            )
        }
        if (run.status === 'failed') {
            return (
                <State
                    icon={<ErrorOutlineIcon sx={iconSx} color="error" />}
                    title={run.error?.errorName ? `Query failed: ${run.error.errorName}` : 'Query failed'}
                    detail={run.error?.message}
                    action={
                        <Button size="small" onClick={() => onTabChange('errors')}>
                            Error details
                        </Button>
                    }
                />
            )
        }
        if (run.status === 'canceled') {
            return (
                <State
                    icon={<BlockIcon sx={iconSx} color="warning" />}
                    title="Query canceled"
                    detail={run.truncated ?? 'The query was canceled before it returned rows.'}
                />
            )
        }
        return (
            <State
                icon={<CheckCircleOutlineIcon sx={iconSx} color="success" />}
                title={run.updateType ? `${run.updateType} completed` : 'No rows'}
                detail={
                    run.updateType
                        ? run.updateCount !== undefined
                            ? `${run.updateCount.toLocaleString()} rows affected.`
                            : undefined
                        : `The query finished and returned no rows${run.columns?.length ? ` (${run.columns.length} columns)` : ''}.`
                }
            />
        )
    }

    const statistics = () => {
        if (!run) {
            return (
                <State
                    icon={<TableRowsOutlinedIcon sx={iconSx} color="disabled" />}
                    title="No query has run in this tab"
                />
            )
        }
        const items: [string, string | undefined][] = [
            ['Query ID', run.queryId],
            ['State', statusLabel || undefined],
            [
                'Progress',
                stats?.progressPercentage !== undefined ? `${stats.progressPercentage.toFixed(0)}%` : undefined,
            ],
            ['Elapsed time', elapsed !== undefined ? formatDuration(elapsed) : undefined],
            ['Queued time', stats ? formatDuration(stats.queuedTimeMillis) : undefined],
            ['CPU time', stats ? formatDuration(stats.cpuTimeMillis) : undefined],
            ['Wall time', stats ? formatDuration(stats.wallTimeMillis) : undefined],
            ['Processed rows', stats ? formatCount(stats.processedRows) : undefined],
            ['Processed data', stats ? formatDataSize(stats.processedBytes) : undefined],
            ['Scanned data', stats ? scannedText(stats) : undefined],
            ['Written data', stats ? formatDataSize(stats.physicalWrittenBytes) : undefined],
            ['Peak memory', stats ? formatDataSize(stats.peakMemoryBytes) : undefined],
            ['Spilled data', stats ? formatDataSize(stats.spilledBytes) : undefined],
            [
                'Splits',
                stats
                    ? `${stats.completedSplits} done · ${stats.runningSplits} running · ${stats.queuedSplits} queued`
                    : undefined,
            ],
            ['Nodes', stats ? String(stats.nodes) : undefined],
            ['Rows fetched', run.rowCount.toLocaleString()],
            ['Result size fetched', formatDataSize(run.bytes)],
        ]
        return (
            <Box sx={{ p: 1.5, overflow: 'auto', flex: 1, minHeight: 0 }}>
                <Box
                    sx={{
                        display: 'grid',
                        gridTemplateColumns: 'repeat(auto-fill, minmax(260px, 1fr))',
                        columnGap: 3,
                        rowGap: 0.25,
                    }}
                >
                    {items
                        .filter(([, value]) => value !== undefined)
                        .map(([label, value]) => (
                            <Stack
                                key={label}
                                direction="row"
                                sx={{
                                    justifyContent: 'space-between',
                                    borderBottom: 1,
                                    borderColor: 'divider',
                                    py: 0.25,
                                }}
                            >
                                <Typography variant="body2" color="text.secondary">
                                    {label}
                                </Typography>
                                <Typography variant="body2" sx={{ fontFamily: 'monospace' }}>
                                    {value}
                                </Typography>
                            </Stack>
                        ))}
                </Box>
                {run.queryId && (
                    <Link
                        href={queryLink(run.queryId)}
                        target="_blank"
                        rel="noopener"
                        variant="body2"
                        sx={{ display: 'block', mt: 1.5 }}
                    >
                        Open query details in the cluster UI
                    </Link>
                )}
            </Box>
        )
    }

    const errors = () => {
        if (!run?.error && !run?.warnings.length) {
            return <State icon={<CheckCircleOutlineIcon sx={iconSx} color="success" />} title="No errors or warnings" />
        }
        const error = run.error
        const location = error?.errorLocation
        return (
            <Box sx={{ p: 1.5, overflow: 'auto', flex: 1, minHeight: 0 }}>
                {error && (
                    <Alert severity="error" sx={{ mb: 1 }}>
                        <Typography variant="body2" sx={{ fontWeight: 700 }}>
                            {[error.errorName, error.errorType, error.errorCode]
                                .filter((item) => item !== undefined)
                                .join(' · ')}
                        </Typography>
                        <Typography variant="body2" sx={{ whiteSpace: 'pre-wrap' }}>
                            {error.message}
                        </Typography>
                        {location && (
                            <Typography variant="caption">
                                Line {location.lineNumber + run.origin.lineNumber - 1}, column{' '}
                                {location.columnNumber + (location.lineNumber === 1 ? run.origin.column - 1 : 0)}
                            </Typography>
                        )}
                    </Alert>
                )}
                {run.warnings.map((warning, index) => (
                    <Alert severity="warning" key={index} sx={{ mb: 1 }}>
                        {warning.warningCode?.name ? `${warning.warningCode.name}: ` : ''}
                        {warning.message}
                    </Alert>
                ))}
                {error?.failureInfo?.stack && (
                    <Box component="details">
                        <Box component="summary" sx={{ cursor: 'pointer', fontSize: 13 }}>
                            Stack trace
                        </Box>
                        <Pre>{error.failureInfo.stack.join('\n')}</Pre>
                    </Box>
                )}
            </Box>
        )
    }

    const planTab = () => (
        <Box sx={{ display: 'flex', flexDirection: 'column', flex: 1, minHeight: 0 }}>
            <Stack direction="row" spacing={2} sx={{ px: 1, py: 0.5, alignItems: 'center', flexShrink: 0 }}>
                <Button size="small" variant="outlined" onClick={onExplain} disabled={plan?.loading}>
                    Explain current statement
                </Button>
                {run?.queryId && (
                    <Link href={queryLink(run.queryId, '?tab=livePlan')} target="_blank" rel="noopener" variant="body2">
                        Live plan of the last query
                    </Link>
                )}
                {plan?.stages && (
                    <Typography variant="caption" color="text.secondary">
                        {plan.stages.length} stage{plan.stages.length === 1 ? '' : 's'}. Select an operator for its
                        outputs and details.
                    </Typography>
                )}
            </Stack>
            {plan?.loading && <LinearProgress />}
            {plan?.error && (
                <State
                    icon={<ErrorOutlineIcon sx={iconSx} color="error" />}
                    title="Unable to explain the statement"
                    detail={plan.error}
                />
            )}
            {plan?.stages && <PlanView stages={plan.stages} />}
            {!plan && (
                <State
                    icon={<TableRowsOutlinedIcon sx={iconSx} color="disabled" />}
                    title="No plan yet"
                    detail="Explain shows the stages and operators Trino would use, without running the statement."
                />
            )}
        </Box>
    )

    const issues = (run?.error ? 1 : 0) + (run?.warnings.length ?? 0)
    const progress = stats?.progressPercentage
    const toggle = (target: Preferences['resultsMode'], label: string, icon: ReactNode) => (
        <Tooltip title={label}>
            <IconButton
                size="small"
                aria-label={label}
                onClick={() => onModeChange(mode === target ? 'split' : target)}
            >
                {icon}
            </IconButton>
        </Tooltip>
    )

    return (
        <Box
            sx={{ display: 'flex', flexDirection: 'column', height: '100%', minHeight: 0, bgcolor: 'background.paper' }}
        >
            <Stack
                direction="row"
                sx={{ alignItems: 'center', borderBottom: 1, borderColor: 'divider', pr: 0.5, flexShrink: 0 }}
            >
                <Tabs
                    value={tab}
                    onChange={(_, value) => {
                        onTabChange(value)
                        if (mode === 'collapsed') onModeChange('split')
                    }}
                    sx={{ minHeight: 32, flexGrow: 1 }}
                >
                    {[
                        ['results', 'Results'],
                        ['statistics', 'Statistics'],
                        ['errors', issues ? `Errors (${issues})` : 'Errors'],
                        ['plan', 'Execution plan'],
                        ['profile', 'Profile'],
                    ].map(([value, label]) => (
                        <Tab
                            key={value}
                            value={value}
                            label={label}
                            sx={{ minHeight: 32, py: 0, px: 1.5, minWidth: 0, textTransform: 'none' }}
                        />
                    ))}
                </Tabs>
                {run && (
                    <Stack direction="row" spacing={1.5} sx={{ alignItems: 'center', mr: 1, whiteSpace: 'nowrap' }}>
                        {run.truncated && (
                            <Chip size="small" color="warning" variant="outlined" label={run.truncated} />
                        )}
                        {run.queryId && (
                            <Link
                                href={queryLink(run.queryId)}
                                target="_blank"
                                rel="noopener"
                                variant="caption"
                                title="Query ID"
                            >
                                {run.queryId}
                            </Link>
                        )}
                        {elapsed !== undefined && (
                            <Typography variant="caption" title="Execution time">
                                {formatDuration(elapsed)}
                            </Typography>
                        )}
                        <Typography variant="caption" title="Rows returned">
                            {rowsText(run.rowCount)}
                        </Typography>
                        {stats && (
                            <Typography
                                variant="caption"
                                title={
                                    reportsScannedBytes(stats)
                                        ? 'Data scanned'
                                        : 'The connector read rows but does not report how many bytes it scanned. The Profile tab shows the rows and their size.'
                                }
                            >
                                {reportsScannedBytes(stats)
                                    ? `${formatDataSize(stats.physicalInputBytes)} scanned`
                                    : 'scan size not reported'}
                            </Typography>
                        )}
                        {running && stats && (
                            <Typography variant="caption" title="Splits completed">
                                {progress !== undefined && `${progress.toFixed(0)}% · `}
                                {stats.completedSplits}/{stats.totalSplits} splits
                            </Typography>
                        )}
                        <Chip size="small" color={STATUS_COLOR[run.status]} label={statusLabel} sx={{ height: 20 }} />
                    </Stack>
                )}
                {mode === 'collapsed'
                    ? toggle('collapsed', 'Show results', <KeyboardArrowUpIcon fontSize="small" />)
                    : toggle('collapsed', 'Hide results', <KeyboardArrowDownIcon fontSize="small" />)}
                {mode === 'maximized'
                    ? toggle('maximized', 'Show editor', <FullscreenExitIcon fontSize="small" />)
                    : toggle('maximized', 'Maximize results', <FullscreenIcon fontSize="small" />)}
            </Stack>
            {running && (
                <LinearProgress
                    variant={progress ? 'determinate' : 'indeterminate'}
                    value={progress ?? 0}
                    sx={{ flexShrink: 0 }}
                />
            )}
            {mode !== 'collapsed' && (
                <Box sx={{ flex: 1, minHeight: 0, display: 'flex', flexDirection: 'column' }}>
                    {tab === 'results' ? (
                        results()
                    ) : tab === 'statistics' ? (
                        statistics()
                    ) : tab === 'errors' ? (
                        errors()
                    ) : tab === 'profile' ? (
                        <ProfilePanel run={run} />
                    ) : (
                        planTab()
                    )}
                </Box>
            )}
        </Box>
    )
}
