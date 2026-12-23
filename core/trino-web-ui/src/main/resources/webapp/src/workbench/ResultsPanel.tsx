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
import { useState } from 'react'
import { Alert, Box, Button, Chip, LinearProgress, Link, Stack, Tab, Tabs, Typography } from '@mui/material'
import { formatCount, formatDataSize, formatDuration } from '../utils/utils'
import { ResultGrid } from './ResultGrid'
import { PlanState, Run, RunStatus } from './store'

const STATUS_COLOR: Record<RunStatus, 'info' | 'success' | 'error' | 'warning'> = {
    running: 'info',
    finished: 'success',
    failed: 'error',
    canceled: 'warning',
}

interface ResultsPanelProps {
    run?: Run
    plan?: PlanState
    pageSize: number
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

const Message = ({ children }: { children: string }) => (
    <Typography color="text.secondary" sx={{ p: 2 }}>
        {children}
    </Typography>
)

// links to the query in the cluster monitoring UI, which shares this page's origin and session
const queryLink = (queryId: string, tab = '') => `./#/queries/${queryId}${tab}`

export const ResultsPanel = ({ run, plan, pageSize, onExplain }: ResultsPanelProps) => {
    const [tab, setTab] = useState('results')
    const stats = run?.stats
    const elapsed = stats?.elapsedTimeMillis ?? run?.elapsedMillis

    const results = () => {
        if (!run) return <Message>Run a query to see results. Press Ctrl+Enter or Cmd+Enter in the editor.</Message>
        if (run.columns?.length && (run.rowCount > 0 || run.status !== 'failed')) {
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
        if (run.status === 'running') return <Message>Running…</Message>
        if (run.status === 'failed') return <Message>The query failed. See the Errors tab.</Message>
        if (run.status === 'canceled') return <Message>The query was canceled.</Message>
        return (
            <Message>
                {run.updateType
                    ? `${run.updateType} completed${run.updateCount !== undefined ? `: ${run.updateCount.toLocaleString()} rows` : ''}`
                    : 'The query returned no rows.'}
            </Message>
        )
    }

    const statistics = () => {
        if (!run) return <Message>No query has run in this tab.</Message>
        const items: [string, string | undefined][] = [
            ['Query ID', run.queryId],
            ['State', stats?.state],
            ['Elapsed time', elapsed !== undefined ? formatDuration(elapsed) : undefined],
            ['Queued time', stats ? formatDuration(stats.queuedTimeMillis) : undefined],
            ['CPU time', stats ? formatDuration(stats.cpuTimeMillis) : undefined],
            ['Wall time', stats ? formatDuration(stats.wallTimeMillis) : undefined],
            ['Processed rows', stats ? formatCount(stats.processedRows) : undefined],
            ['Processed data', stats ? formatDataSize(stats.processedBytes) : undefined],
            ['Scanned data', stats ? formatDataSize(stats.physicalInputBytes) : undefined],
            ['Written data', stats ? formatDataSize(stats.physicalWrittenBytes) : undefined],
            ['Peak memory', stats ? formatDataSize(stats.peakMemoryBytes) : undefined],
            ['Spilled data', stats ? formatDataSize(stats.spilledBytes) : undefined],
            ['Splits', stats ? `${stats.completedSplits} / ${stats.totalSplits}` : undefined],
            ['Nodes', stats ? String(stats.nodes) : undefined],
            ['Rows fetched', run.rowCount.toLocaleString()],
            ['Result size fetched', formatDataSize(run.bytes)],
        ]
        return (
            <Box sx={{ p: 2, overflow: 'auto', flex: 1, minHeight: 0 }}>
                <Box sx={{ display: 'grid', gridTemplateColumns: 'max-content 1fr', columnGap: 3, rowGap: 0.5 }}>
                    {items
                        .filter(([, value]) => value !== undefined)
                        .flatMap(([label, value]) => [
                            <Typography key={label} variant="body2" color="text.secondary">
                                {label}
                            </Typography>,
                            <Typography key={label + 'v'} variant="body2" sx={{ fontFamily: 'monospace' }}>
                                {value}
                            </Typography>,
                        ])}
                </Box>
                {run.queryId && (
                    <Link href={queryLink(run.queryId)} target="_blank" rel="noopener" sx={{ display: 'block', mt: 2 }}>
                        Open query details in the cluster UI
                    </Link>
                )}
            </Box>
        )
    }

    const errors = () => {
        if (!run?.error && !run?.warnings.length) return <Message>No errors or warnings.</Message>
        const error = run.error
        const location = error?.errorLocation
        return (
            <Box sx={{ p: 2, overflow: 'auto', flex: 1, minHeight: 0 }}>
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
            <Stack direction="row" spacing={2} sx={{ p: 1, alignItems: 'center' }}>
                <Button size="small" variant="outlined" onClick={onExplain} disabled={plan?.loading}>
                    Explain current statement
                </Button>
                {run?.queryId && (
                    <Link href={queryLink(run.queryId, '?tab=livePlan')} target="_blank" rel="noopener">
                        Live plan of the last query
                    </Link>
                )}
            </Stack>
            {plan?.loading && <LinearProgress />}
            {plan?.error && <Alert severity="error">{plan.error}</Alert>}
            {plan?.text && <Pre>{plan.text}</Pre>}
        </Box>
    )

    // once fetching has stopped, the last state the server reported may be stale (for example
    // RUNNING for a query canceled at the row limit), so only a terminal server state is shown
    const serverState = stats?.state
    const statusLabel =
        serverState && (run?.status === 'running' || serverState === 'FINISHED' || serverState === 'FAILED')
            ? serverState
            : (run?.status.toUpperCase() ?? '')

    const issues = (run?.error ? 1 : 0) + (run?.warnings.length ?? 0)

    return (
        <Box sx={{ display: 'flex', flexDirection: 'column', height: '100%', minHeight: 0 }}>
            <Stack direction="row" sx={{ alignItems: 'center', borderBottom: 1, borderColor: 'divider', pr: 1 }}>
                <Tabs value={tab} onChange={(_, value) => setTab(value)} sx={{ minHeight: 36, flexGrow: 1 }}>
                    {[
                        ['results', 'Results'],
                        ['statistics', 'Statistics'],
                        ['errors', issues ? `Errors (${issues})` : 'Errors'],
                        ['plan', 'Execution plan'],
                    ].map(([value, label]) => (
                        <Tab
                            key={value}
                            value={value}
                            label={label}
                            sx={{ minHeight: 36, py: 0, textTransform: 'none' }}
                        />
                    ))}
                </Tabs>
                {run && (
                    <Stack direction="row" spacing={1.5} sx={{ alignItems: 'center' }}>
                        {run.truncated && (
                            <Chip size="small" color="warning" variant="outlined" label={run.truncated} />
                        )}
                        {run.queryId && (
                            <Link href={queryLink(run.queryId)} target="_blank" rel="noopener" variant="caption">
                                {run.queryId}
                            </Link>
                        )}
                        {elapsed !== undefined && <Typography variant="caption">{formatDuration(elapsed)}</Typography>}
                        {stats && (
                            <Typography variant="caption">
                                {formatCount(stats.processedRows)} rows · {formatDataSize(stats.physicalInputBytes)}{' '}
                                scanned
                            </Typography>
                        )}
                        <Chip size="small" color={STATUS_COLOR[run.status]} label={statusLabel} />
                    </Stack>
                )}
            </Stack>
            {run?.status === 'running' && (
                <LinearProgress
                    variant={stats?.progressPercentage ? 'determinate' : 'indeterminate'}
                    value={stats?.progressPercentage ?? 0}
                />
            )}
            <Box sx={{ flex: 1, minHeight: 0, display: 'flex', flexDirection: 'column' }}>
                {tab === 'results'
                    ? results()
                    : tab === 'statistics'
                      ? statistics()
                      : tab === 'errors'
                        ? errors()
                        : planTab()}
            </Box>
        </Box>
    )
}
