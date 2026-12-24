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
import { useEffect, useRef, useState } from 'react'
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
    TextField,
    Toolbar,
    Tooltip,
    Typography,
} from '@mui/material'
import BookmarkBorderIcon from '@mui/icons-material/BookmarkBorder'
import BrightnessAutoOutlinedIcon from '@mui/icons-material/BrightnessAutoOutlined'
import DarkModeOutlinedIcon from '@mui/icons-material/DarkModeOutlined'
import HistoryIcon from '@mui/icons-material/History'
import TableChartOutlinedIcon from '@mui/icons-material/TableChartOutlined'
import LightModeOutlinedIcon from '@mui/icons-material/LightModeOutlined'
import LogoutIcon from '@mui/icons-material/Logout'
import SettingsOutlinedIcon from '@mui/icons-material/SettingsOutlined'
import StorageIcon from '@mui/icons-material/Storage'
import { statsApi } from '../api/webapp/api'
import trinoLogo from '../assets/trino.svg'
import { useAuth } from '../components/AuthContext'
import { Theme as ThemeStore, useConfigStore } from '../store'
import { Explorer } from './Explorer'
import { metadataCache } from './metadataCache'
import { History, SavedQueries } from './QueryLists'
import { QueryArea } from './QueryArea'
import { Splitter } from './Splitter'
import {
    cancelAllRuns,
    DEFAULT_PREFERENCES,
    executeStatement,
    openEditor,
    Preferences,
    useRunStore,
    useWorkbenchStore,
} from './store'

const MIN_SIDEBAR_WIDTH = 200
const MAX_SIDEBAR_WIDTH = 640
const STATUS_INTERVAL_MILLIS = 5_000

const useClusterStatus = () => {
    const [status, setStatus] = useState<{
        connected: boolean
        workers?: number
        running?: number
        queued?: number
    } | null>(null)
    useEffect(() => {
        let active = true
        const check = () =>
            statsApi().then((response) => {
                if (active) {
                    setStatus({
                        connected: response.status === 200,
                        workers: response.data?.activeWorkers,
                        running: response.data?.runningQueries,
                        queued: response.data?.queuedQueries,
                    })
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
    ['metadataTtlMinutes', 'Metadata cache lifetime (minutes)', '0 keeps metadata until it is refreshed', 0],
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
                    <FormControlLabel
                        label="Only show tables I can query"
                        control={
                            <Switch
                                checked={draft.checkTableAccess}
                                onChange={(event) => setDraft({ ...draft, checkTableAccess: event.target.checked })}
                            />
                        }
                    />
                    <Typography variant="caption" color="text.secondary">
                        Checking access reads one row of each table when a schema is expanded.
                    </Typography>
                    <Typography variant="caption" color="text.secondary">
                        Tabs, saved queries, history and these settings are stored in this browser only. Credentials are
                        never stored.
                    </Typography>
                </Stack>
            </DialogContent>
            <DialogActions>
                <Button
                    onClick={() =>
                        // the layout is not a setting of this dialog
                        setDraft({
                            ...DEFAULT_PREFERENCES,
                            resultsHeight: draft.resultsHeight,
                            resultsMode: draft.resultsMode,
                            sidebarWidth: draft.sidebarWidth,
                            sidebarOpen: draft.sidebarOpen,
                        })
                    }
                >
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

const THEMES = [
    [ThemeStore.Auto, 'System theme', <BrightnessAutoOutlinedIcon fontSize="small" key="auto" />],
    [ThemeStore.Light, 'Light theme', <LightModeOutlinedIcon fontSize="small" key="light" />],
    [ThemeStore.Dark, 'Dark theme', <DarkModeOutlinedIcon fontSize="small" key="dark" />],
] as const

const PANELS = [
    ['explorer', 'Data explorer', <StorageIcon fontSize="small" key="explorer" />],
    ['recent', 'Recent tables', <TableChartOutlinedIcon fontSize="small" key="recent" />],
    ['saved', 'Saved queries', <BookmarkBorderIcon fontSize="small" key="saved" />],
    ['history', 'Query history', <HistoryIcon fontSize="small" key="history" />],
] as const

/** Shows the workbench once the state kept in the browser is known to belong to the user who is logged in. */
export const Workbench = () => {
    const { authInfo } = useAuth()
    const user = authInfo?.username ?? ''
    const owner = useWorkbenchStore((state) => state.owner)
    const claim = useWorkbenchStore((state) => state.claim)
    useEffect(() => claim(user), [claim, user])
    return owner === user ? <WorkbenchContent /> : null
}

const WorkbenchContent = () => {
    const { authInfo, logout } = useAuth()
    const status = useClusterStatus()
    const config = useConfigStore()
    const openTab = useWorkbenchStore((state) => state.openTab)
    const setPreferences = useWorkbenchStore((state) => state.setPreferences)
    const saved = useWorkbenchStore((state) => state.saved)
    const history = useWorkbenchStore((state) => state.history)
    const { metadataTtlMinutes, sidebarOpen } = useWorkbenchStore((state) => state.preferences)
    const storedWidth = useWorkbenchStore((state) => state.preferences.sidebarWidth)
    const [sidebar, setSidebar] = useState<(typeof PANELS)[number][0]>('explorer')
    const [sidebarWidth, setSidebarWidth] = useState(storedWidth)
    // the drag handlers are captured when a drag starts, so they share state through a ref
    const drag = useRef({ origin: storedWidth, width: storedWidth })
    const [settingsOpen, setSettingsOpen] = useState(false)

    useEffect(() => {
        document.title = 'Trino SQL Workbench'
        // leaving the page cancels the queries it started, releasing their resources on the cluster
        const leave = () => {
            cancelAllRuns()
            metadataCache.flush()
        }
        window.addEventListener('pagehide', leave)
        return () => {
            window.removeEventListener('pagehide', leave)
            leave()
            // results are not kept for whoever logs in next
            useRunStore.setState({ runs: {} })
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

    const themeIndex = Math.max(
        0,
        THEMES.findIndex(([theme]) => theme === config.theme)
    )
    const nextTheme = THEMES[(themeIndex + 1) % THEMES.length]

    const statusText =
        status === null
            ? 'Connecting…'
            : status.connected
              ? `${status.workers ?? 0} workers · ${status.running ?? 0} running · ${status.queued ?? 0} queued`
              : 'Disconnected'

    return (
        <Box sx={{ display: 'flex', flexDirection: 'column', height: '100vh', fontSize: 13 }}>
            <AppBar position="static" elevation={0}>
                <Toolbar variant="dense" disableGutters sx={{ gap: 1, minHeight: 40, height: 40, px: 1 }}>
                    <Box component="img" sx={{ height: 28 }} alt="" src={trinoLogo} />
                    <Typography noWrap sx={{ fontSize: 15, fontWeight: 500 }}>
                        Trino SQL Workbench
                    </Typography>
                    <Button color="inherit" size="small" href="./" sx={{ textTransform: 'none', opacity: 0.85 }}>
                        Cluster UI
                    </Button>
                    <Box sx={{ flexGrow: 1 }} />
                    <Tooltip title="Cluster status: active workers, running queries and queued queries">
                        <Chip
                            size="small"
                            component="a"
                            href="./"
                            clickable
                            color={status === null ? 'default' : status.connected ? 'success' : 'error'}
                            label={statusText}
                            sx={{ height: 22 }}
                        />
                    </Tooltip>
                    <Typography variant="body2" noWrap title="Current user">
                        {authInfo?.username}
                    </Typography>
                    <Tooltip title={`${THEMES[themeIndex][1]}. Switch to ${nextTheme[1].toLowerCase()}`}>
                        <IconButton
                            color="inherit"
                            size="small"
                            aria-label={`Switch to ${nextTheme[1].toLowerCase()}`}
                            onClick={() => config.update((value) => (value.theme = nextTheme[0]))}
                        >
                            {THEMES[themeIndex][2]}
                        </IconButton>
                    </Tooltip>
                    <Tooltip title="Settings">
                        <IconButton
                            color="inherit"
                            size="small"
                            aria-label="Settings"
                            onClick={() => setSettingsOpen(true)}
                        >
                            <SettingsOutlinedIcon fontSize="small" />
                        </IconButton>
                    </Tooltip>
                    <Tooltip title="Log out">
                        <IconButton
                            color="inherit"
                            size="small"
                            aria-label="Log out"
                            onClick={() => logout({ redirect: authInfo?.authType != 'form' })}
                        >
                            <LogoutIcon fontSize="small" />
                        </IconButton>
                    </Tooltip>
                </Toolbar>
            </AppBar>
            <Box sx={{ display: 'flex', flex: 1, minHeight: 0 }}>
                {/* selecting the open panel again collapses the sidebar */}
                <Stack
                    component="nav"
                    aria-label="Sidebar panels"
                    spacing={0.5}
                    sx={{
                        width: 40,
                        flexShrink: 0,
                        py: 0.5,
                        alignItems: 'center',
                        borderRight: 1,
                        borderColor: 'divider',
                        bgcolor: 'background.paper',
                    }}
                >
                    {PANELS.map(([value, label, icon]) => {
                        const active = sidebarOpen && sidebar === value
                        return (
                            <Tooltip
                                key={value}
                                title={active ? `Hide ${label.toLowerCase()}` : label}
                                placement="right"
                            >
                                <IconButton
                                    size="small"
                                    aria-label={label}
                                    aria-pressed={active}
                                    color={active ? 'secondary' : 'default'}
                                    onClick={() => {
                                        setPreferences({ sidebarOpen: !active })
                                        setSidebar(value)
                                    }}
                                >
                                    {icon}
                                </IconButton>
                            </Tooltip>
                        )
                    })}
                </Stack>
                {/* the explorer stays mounted so its expanded tree survives hiding and switching panels */}
                <Box
                    sx={{
                        width: sidebarWidth,
                        flexShrink: 0,
                        display: sidebarOpen ? 'flex' : 'none',
                        flexDirection: 'column',
                        bgcolor: 'background.paper',
                        minWidth: 0,
                    }}
                >
                    <Typography
                        variant="caption"
                        color="text.secondary"
                        sx={{ px: 1, pt: 0.5, fontWeight: 600, letterSpacing: 0.4 }}
                    >
                        {PANELS.find(([value]) => value === sidebar)![1].toUpperCase()}
                    </Typography>
                    <Box
                        sx={{
                            display: sidebar === 'explorer' || sidebar === 'recent' ? 'block' : 'none',
                            flex: 1,
                            minHeight: 0,
                        }}
                    >
                        <Explorer
                            onOpenQuery={openQuery}
                            onAppendQuery={(name, sql) => openEditor.append?.(sql) || openQuery(name, sql, true)}
                            recentOnly={sidebar === 'recent'}
                            onShowTree={() => setSidebar('explorer')}
                        />
                    </Box>
                    {sidebar === 'saved' && (
                        <SavedQueries items={saved} onRun={(name, sql) => openQuery(name, sql, true)} />
                    )}
                    {sidebar === 'history' && (
                        <History items={history} onRun={(name, sql) => openQuery(name, sql, true)} />
                    )}
                </Box>
                {sidebarOpen && (
                    <Splitter
                        orientation="vertical"
                        label="Resize sidebar"
                        onStart={() => (drag.current.origin = sidebarWidth)}
                        onDrag={(delta) => {
                            const width = Math.max(
                                MIN_SIDEBAR_WIDTH,
                                Math.min(MAX_SIDEBAR_WIDTH, drag.current.origin + delta)
                            )
                            drag.current.width = width
                            setSidebarWidth(width)
                        }}
                        onEnd={() => setPreferences({ sidebarWidth: drag.current.width })}
                    />
                )}
                <QueryArea />
            </Box>
            {settingsOpen && <SettingsDialog onClose={() => setSettingsOpen(false)} />}
        </Box>
    )
}

export default Workbench
