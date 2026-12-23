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
import { ReactNode, useState } from 'react'
import {
    Box,
    Button,
    Dialog,
    DialogActions,
    DialogTitle,
    IconButton,
    InputAdornment,
    Stack,
    TextField,
    Tooltip,
    Typography,
} from '@mui/material'
import DeleteOutlineIcon from '@mui/icons-material/DeleteOutlined'
import EditOutlinedIcon from '@mui/icons-material/EditOutlined'
import PlayArrowIcon from '@mui/icons-material/PlayArrow'
import SearchIcon from '@mui/icons-material/Search'
import { formatDuration, formatShortDateTime } from '../utils/utils'
import { NameDialog } from './NameDialog'
import { HistoryEntry, SavedQuery, useWorkbenchStore } from './store'

interface ListProps<T> {
    items: T[]
    // opens the statement in a new tab and runs it
    onRun: (name: string, sql: string) => void
}

const rowSx = {
    px: 1,
    py: 0.5,
    cursor: 'pointer',
    alignItems: 'center',
    borderBottom: 1,
    borderColor: 'divider',
    '&:hover': { bgcolor: 'action.hover' },
    '& .row-actions': { visibility: 'hidden' },
    '&:hover .row-actions, &:focus-within .row-actions': { visibility: 'visible' },
}

const Empty = ({ children }: { children: string }) => (
    <Typography variant="body2" color="text.secondary" sx={{ p: 1.5 }}>
        {children}
    </Typography>
)

const Search = ({ label, value, onChange }: { label: string; value: string; onChange: (value: string) => void }) => (
    <TextField
        size="small"
        fullWidth
        variant="standard"
        placeholder={label}
        value={value}
        onChange={(event) => onChange(event.target.value)}
        sx={{ px: 1, py: 0.5, flexShrink: 0 }}
        slotProps={{
            htmlInput: { 'aria-label': label },
            input: {
                startAdornment: (
                    <InputAdornment position="start">
                        <SearchIcon sx={{ fontSize: 16 }} />
                    </InputAdornment>
                ),
            },
        }}
    />
)

const action = (label: string, icon: ReactNode, onClick: () => void) => (
    <Tooltip title={label}>
        <IconButton
            size="small"
            aria-label={label}
            onClick={(event) => {
                event.stopPropagation()
                onClick()
            }}
            sx={{ p: 0.25 }}
        >
            {icon}
        </IconButton>
    </Tooltip>
)

const includes = (text: string, search: string) => text.toLowerCase().includes(search.trim().toLowerCase())
const iconSx = { fontSize: 16 }

export const SavedQueries = ({ items: saved, onRun }: ListProps<SavedQuery>) => {
    const { openSaved, renameSaved, deleteSaved } = useWorkbenchStore.getState()
    const [search, setSearch] = useState('')
    const [renaming, setRenaming] = useState<string | null>(null)
    const [deleting, setDeleting] = useState<string | null>(null)
    const target = (id: string | null) => saved.find((item) => item.id === id)
    if (saved.length === 0) return <Empty>Saved queries appear here. Use Save in the editor toolbar.</Empty>
    const matches = saved.filter((query) => includes(query.name, search) || includes(query.sql, search))
    return (
        <Box sx={{ display: 'flex', flexDirection: 'column', flex: 1, minHeight: 0 }}>
            <Search label="Search saved queries" value={search} onChange={setSearch} />
            <Box sx={{ overflow: 'auto', flex: 1, minHeight: 0 }}>
                {matches.length === 0 && <Empty>No saved query matches.</Empty>}
                {matches.map((query) => (
                    <Stack
                        key={query.id}
                        direction="row"
                        role="button"
                        tabIndex={0}
                        title="Open to edit. Save in the editor updates it."
                        onClick={() => openSaved(query.id)}
                        onKeyDown={(event) => event.key === 'Enter' && openSaved(query.id)}
                        sx={rowSx}
                    >
                        <Box sx={{ flexGrow: 1, minWidth: 0 }}>
                            <Typography variant="body2" noWrap>
                                {query.name}
                            </Typography>
                            <Typography variant="caption" color="text.secondary" noWrap sx={{ display: 'block' }}>
                                {formatShortDateTime(new Date(query.updatedAt))} · {query.sql.trim().split('\n')[0]}
                            </Typography>
                        </Box>
                        <Stack direction="row" className="row-actions">
                            {action(`Run ${query.name}`, <PlayArrowIcon sx={iconSx} />, () =>
                                onRun(query.name, query.sql)
                            )}
                            {action(`Rename ${query.name}`, <EditOutlinedIcon sx={iconSx} />, () =>
                                setRenaming(query.id)
                            )}
                            {action(`Delete ${query.name}`, <DeleteOutlineIcon sx={iconSx} />, () =>
                                setDeleting(query.id)
                            )}
                        </Stack>
                    </Stack>
                ))}
            </Box>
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

export const History = ({ items: history, onRun }: ListProps<HistoryEntry>) => {
    const { openTab, clearHistory, removeHistory } = useWorkbenchStore.getState()
    const [search, setSearch] = useState('')
    if (history.length === 0) return <Empty>Queries you run appear here.</Empty>
    const matches = history.filter(
        (entry) =>
            includes(entry.sql, search) || includes(entry.status, search) || includes(entry.queryId ?? '', search)
    )
    return (
        <Box sx={{ display: 'flex', flexDirection: 'column', flex: 1, minHeight: 0 }}>
            <Search label="Search history by text, status or query ID" value={search} onChange={setSearch} />
            <Box sx={{ overflow: 'auto', flex: 1, minHeight: 0 }}>
                {matches.length === 0 && <Empty>No query in the history matches.</Empty>}
                {matches.map((entry) => (
                    <Stack
                        key={entry.id}
                        direction="row"
                        role="button"
                        tabIndex={0}
                        title={entry.error ?? entry.sql}
                        onClick={() => openTab({ sql: entry.sql })}
                        onKeyDown={(event) => event.key === 'Enter' && openTab({ sql: entry.sql })}
                        sx={rowSx}
                    >
                        <Box sx={{ flexGrow: 1, minWidth: 0 }}>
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
                        <Stack direction="row" className="row-actions">
                            {action('Run again', <PlayArrowIcon sx={iconSx} />, () => onRun('Rerun', entry.sql))}
                            {action('Remove from history', <DeleteOutlineIcon sx={iconSx} />, () =>
                                removeHistory(entry.id)
                            )}
                        </Stack>
                    </Stack>
                ))}
            </Box>
            <Button size="small" onClick={clearHistory} sx={{ m: 0.5, flexShrink: 0 }}>
                Clear history
            </Button>
        </Box>
    )
}
