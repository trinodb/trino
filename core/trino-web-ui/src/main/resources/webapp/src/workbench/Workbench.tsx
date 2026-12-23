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
import { useEffect, useState } from 'react'
import {
    AppBar,
    Box,
    Button,
    Chip,
    Dialog,
    DialogActions,
    DialogContent,
    DialogTitle,
    FormControlLabel,
    IconButton,
    MenuItem,
    Stack,
    Switch,
    Tab,
    Tabs,
    TextField,
    Toolbar,
    Tooltip,
    Typography,
} from '@mui/material'
import DeleteOutlineIcon from '@mui/icons-material/DeleteOutlined'
import EditOutlinedIcon from '@mui/icons-material/EditOutlined'
import LogoutIcon from '@mui/icons-material/Logout'
import SettingsOutlinedIcon from '@mui/icons-material/SettingsOutlined'
import { statsApi } from '../api/webapp/api'
import trinoLogo from '../assets/trino.svg'
import { useAuth } from '../components/AuthContext'
import { Theme as ThemeStore, useConfigStore } from '../store'
import { formatDuration, formatShortDateTime } from '../utils/utils'
import { Explorer } from './Explorer'
import { metadataCache } from './metadataCache'
import { NameDialog } from './NameDialog'
import { QueryArea } from './QueryArea'
import { cancelAllRuns, DEFAULT_PREFERENCES, executeStatement, Preferences, useWorkbenchStore } from './store'

const SIDEBAR_WIDTH = 320
const STATUS_INTERVAL_MILLIS = 10_000

const useClusterStatus = () => {
    const [status, setStatus] = useState<{ connected: boolean; workers?: number } | null>(null)
    useEffect(() => {
        let active = true
        const check = () =>
            statsApi().then((response) => {
                if (active) {
                    setStatus({ connected: response.status === 200, workers: response.data?.activeWorkers })
                }
            })
        check()
        const timer = setInterval(check, STATUS_INTERVAL_MILLIS)
        return () => {
            active = false
            clearInterval(timer)
        }
    }, [])
    return status
}

const NUMBER_SETTINGS: [keyof Preferences, string, string, number][] = [
    ['rowLimit', 'Result row limit', 'Fetching stops and the query is canceled at this many rows', 1],
    ['maxResultMegabytes', 'Result memory limit (MB)', 'Fetching stops when results exceed this size', 1],
    ['timeoutSeconds', 'Execution time limit (seconds)', '0 disables the limit', 0],
    ['metadataTtlMinutes', 'Metadata cache lifetime (minutes)', 'Data explorer and autocomplete metadata', 1],
    ['pageSize', 'Rows per page', 'Rows shown per results page', 10],
    ['fontSize', 'Editor font size', '', 8],
]

const SettingsDialog = ({ onClose }: { onClose: () => void }) => {
    const { preferences, setPreferences } = useWorkbenchStore()
    const config = useConfigStore()
    const [draft, setDraft] = useState<Preferences>(preferences)
    const valid = NUMBER_SETTINGS.every(
        ([key, , , min]) => Number.isFinite(draft[key]) && (draft[key] as number) >= min
    )
    return (
        <Dialog open onClose={onClose} fullWidth maxWidth="xs">
            <DialogTitle>Workbench settings</DialogTitle>
            <DialogContent>
                <Stack spacing={2} sx={{ mt: 1 }}>
                    <TextField
                        select
                        size="small"
                        label="Theme"
                        value={config.theme}
                        onChange={(event) => config.update((value) => (value.theme = event.target.value as ThemeStore))}
                    >
                        <MenuItem value={ThemeStore.Auto}>System</MenuItem>
                        <MenuItem value={ThemeStore.Light}>Light</MenuItem>
                        <MenuItem value={ThemeStore.Dark}>Dark</MenuItem>
                    </TextField>
                    {NUMBER_SETTINGS.map(([key, label, help, min]) => (
                        <TextField
                            key={key}
                            size="small"
                            type="number"
                            label={label}
                            helperText={help}
                            value={Number.isFinite(draft[key]) ? draft[key] : ''}
                            error={!((draft[key] as number) >= min)}
                            onChange={(event) => setDraft({ ...draft, [key]: parseInt(event.target.value, 10) })}
                        />
                    ))}
                    <FormControlLabel
                        label="Wrap long lines in the editor"
                        control={
                            <Switch
                                checked={draft.wordWrap}
                                onChange={(event) => setDraft({ ...draft, wordWrap: event.target.checked })}
                            />
                        }
                    />
                    <Typography variant="caption" color="text.secondary">
                        Tabs, saved queries, history and these settings are stored in this browser only. Credentials are
                        never stored.
                    </Typography>
                </Stack>
            </DialogContent>
            <DialogActions>
                <Button onClick={() => setDraft({ ...DEFAULT_PREFERENCES, resultsHeight: draft.resultsHeight })}>
                    Reset
                </Button>
                <Box sx={{ flexGrow: 1 }} />
                <Button onClick={onClose}>Cancel</Button>
                <Button
                    variant="contained"
                    disabled={!valid}
                    onClick={() => {
                        setPreferences(draft)
                        onClose()
                    }}
                >
                    Save
                </Button>
            </DialogActions>
        </Dialog>
    )
}

const rowSx = {
    px: 1.5,
    py: 0.75,
    cursor: 'pointer',
    borderBottom: 1,
    borderColor: 'divider',
    '&:hover': { bgcolor: 'action.hover' },
}

const Empty = ({ children }: { children: string }) => (
    <Typography variant="body2" color="text.secondary" sx={{ p: 2 }}>
        {children}
    </Typography>
)

const SavedQueries = () => {
    const { saved, openSaved, renameSaved, deleteSaved } = useWorkbenchStore()
    const [renaming, setRenaming] = useState<string | null>(null)
    const [deleting, setDeleting] = useState<string | null>(null)
    const target = (id: string | null) => saved.find((item) => item.id === id)
    if (saved.length === 0) return <Empty>Saved queries appear here. Use Save in the editor toolbar.</Empty>
    return (
        <Box sx={{ overflow: 'auto', flex: 1, minHeight: 0 }}>
            {saved.map((query) => (
                <Stack
                    key={query.id}
                    direction="row"
                    role="button"
                    tabIndex={0}
                    onClick={() => openSaved(query.id)}
                    onKeyDown={(event) => event.key === 'Enter' && openSaved(query.id)}
                    sx={{ ...rowSx, alignItems: 'center' }}
                >
                    <Box sx={{ flexGrow: 1, minWidth: 0 }}>
                        <Typography variant="body2" noWrap>
                            {query.name}
                        </Typography>
                        <Typography variant="caption" color="text.secondary" noWrap sx={{ display: 'block' }}>
                            {formatShortDateTime(new Date(query.updatedAt))} · {query.sql.trim().split('\n')[0]}
                        </Typography>
                    </Box>
                    <IconButton
                        size="small"
                        aria-label={`Rename ${query.name}`}
                        onClick={(event) => {
                            event.stopPropagation()
                            setRenaming(query.id)
                        }}
                    >
                        <EditOutlinedIcon sx={{ fontSize: 16 }} />
                    </IconButton>
                    <IconButton
                        size="small"
                        aria-label={`Delete ${query.name}`}
                        onClick={(event) => {
                            event.stopPropagation()
                            setDeleting(query.id)
                        }}
                    >
                        <DeleteOutlineIcon sx={{ fontSize: 16 }} />
                    </IconButton>
                </Stack>
            ))}
            {renaming && (
                <NameDialog
                    title="Rename saved query"
                    initial={target(renaming)?.name ?? ''}
                    onClose={() => setRenaming(null)}
                    onSubmit={(name) => renameSaved(renaming, name)}
                />
            )}
            <Dialog open={Boolean(deleting)} onClose={() => setDeleting(null)}>
                <DialogTitle>Delete “{target(deleting)?.name}”?</DialogTitle>
                <DialogActions>
                    <Button onClick={() => setDeleting(null)}>Cancel</Button>
                    <Button
                        color="error"
                        onClick={() => {
                            if (deleting) deleteSaved(deleting)
                            setDeleting(null)
                        }}
                    >
                        Delete
                    </Button>
                </DialogActions>
            </Dialog>
        </Box>
    )
}

const History = () => {
    const { history, openTab, clearHistory } = useWorkbenchStore()
    if (history.length === 0) return <Empty>Queries you run appear here.</Empty>
    return (
        <Box sx={{ display: 'flex', flexDirection: 'column', flex: 1, minHeight: 0 }}>
            <Box sx={{ overflow: 'auto', flex: 1, minHeight: 0 }}>
                {history.map((entry) => (
                    <Box
                        key={entry.id}
                        role="button"
                        tabIndex={0}
                        title={entry.error ?? entry.sql}
                        onClick={() => openTab({ sql: entry.sql })}
                        onKeyDown={(event) => event.key === 'Enter' && openTab({ sql: entry.sql })}
                        sx={rowSx}
                    >
                        <Typography variant="body2" noWrap sx={{ fontFamily: 'monospace', fontSize: 12 }}>
                            {entry.sql.replace(/\s+/g, ' ')}
                        </Typography>
                        <Typography
                            variant="caption"
                            color={entry.status === 'failed' ? 'error' : 'text.secondary'}
                            noWrap
                            sx={{ display: 'block' }}
                        >
                            {entry.status} · {formatShortDateTime(new Date(entry.startedAt))} ·{' '}
                            {formatDuration(entry.elapsedMillis)} · {entry.rows.toLocaleString()} rows
                        </Typography>
                    </Box>
                ))}
            </Box>
            <Button size="small" onClick={clearHistory} sx={{ m: 0.5 }}>
                Clear history
            </Button>
        </Box>
    )
}

export const Workbench = () => {
    const { authInfo, logout } = useAuth()
    const status = useClusterStatus()
    const openTab = useWorkbenchStore((state) => state.openTab)
    const metadataTtlMinutes = useWorkbenchStore((state) => state.preferences.metadataTtlMinutes)
    const [sidebar, setSidebar] = useState('explorer')
    const [settingsOpen, setSettingsOpen] = useState(false)

    useEffect(() => {
        document.title = 'Trino SQL Workbench'
        // leaving the page cancels the queries it started, releasing their resources on the cluster
        window.addEventListener('pagehide', cancelAllRuns)
        return () => {
            window.removeEventListener('pagehide', cancelAllRuns)
            cancelAllRuns()
        }
    }, [])

    useEffect(() => {
        metadataCache.ttlMillis = metadataTtlMinutes * 60_000
    }, [metadataTtlMinutes])

    const openQuery = (name: string, sql: string, run: boolean) => {
        const tab = openTab({ name, sql })
        if (run) {
            executeStatement(tab.id, sql, { lineNumber: 1, column: 1 })
        }
    }

    return (
        <Box sx={{ display: 'flex', flexDirection: 'column', height: '100vh' }}>
            <AppBar position="static" elevation={0}>
                <Toolbar variant="dense" sx={{ gap: 1.5 }}>
                    <Box component="img" sx={{ height: 34 }} alt="" src={trinoLogo} />
                    <Typography variant="h6" noWrap sx={{ fontWeight: 400 }}>
                        Trino SQL Workbench
                    </Typography>
                    <Button color="inherit" size="small" href="./" sx={{ textTransform: 'none' }}>
                        Cluster UI
                    </Button>
                    <Box sx={{ flexGrow: 1 }} />
                    <Chip
                        size="small"
                        color={status === null ? 'default' : status.connected ? 'success' : 'error'}
                        label={
                            status === null
                                ? 'Connecting…'
                                : status.connected
                                  ? `Connected · ${status.workers ?? 0} workers`
                                  : 'Disconnected'
                        }
                    />
                    <Typography variant="body2" noWrap title="Current user">
                        {authInfo?.username}
                    </Typography>
                    <Tooltip title="Settings">
                        <IconButton color="inherit" aria-label="Settings" onClick={() => setSettingsOpen(true)}>
                            <SettingsOutlinedIcon fontSize="small" />
                        </IconButton>
                    </Tooltip>
                    <Tooltip title="Log out">
                        <IconButton
                            color="inherit"
                            aria-label="Log out"
                            onClick={() => logout({ redirect: authInfo?.authType != 'form' })}
                        >
                            <LogoutIcon fontSize="small" />
                        </IconButton>
                    </Tooltip>
                </Toolbar>
            </AppBar>
            <Box sx={{ display: 'flex', flex: 1, minHeight: 0 }}>
                <Box
                    sx={{
                        width: SIDEBAR_WIDTH,
                        flexShrink: 0,
                        display: 'flex',
                        flexDirection: 'column',
                        borderRight: 1,
                        borderColor: 'divider',
                        bgcolor: 'background.paper',
                    }}
                >
                    <Tabs
                        value={sidebar}
                        onChange={(_, value) => setSidebar(value)}
                        variant="fullWidth"
                        sx={{ minHeight: 36, borderBottom: 1, borderColor: 'divider' }}
                    >
                        {[
                            ['explorer', 'Explorer'],
                            ['saved', 'Saved'],
                            ['history', 'History'],
                        ].map(([value, label]) => (
                            <Tab
                                key={value}
                                value={value}
                                label={label}
                                sx={{ minHeight: 36, py: 0, textTransform: 'none' }}
                            />
                        ))}
                    </Tabs>
                    {/* the explorer stays mounted so its expanded tree survives switching sidebar tabs */}
                    <Box sx={{ display: sidebar === 'explorer' ? 'block' : 'none', flex: 1, minHeight: 0 }}>
                        <Explorer onOpenQuery={openQuery} />
                    </Box>
                    {sidebar === 'saved' && <SavedQueries />}
                    {sidebar === 'history' && <History />}
                </Box>
                <QueryArea />
            </Box>
            {settingsOpen && <SettingsDialog onClose={() => setSettingsOpen(false)} />}
        </Box>
    )
}

export default Workbench
