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
import { memo, useDeferredValue, useMemo, useState } from 'react'
import { Box, Button, InputBase, Stack, TablePagination, Typography } from '@mui/material'
import ArrowDownwardIcon from '@mui/icons-material/ArrowDownward'
import ArrowUpwardIcon from '@mui/icons-material/ArrowUpward'
import { useSnackbar } from '../components/SnackbarContext'
import { cellText, compareCells, rowsText, toCsv } from './sql'
import { Column } from './statementClient'
import { useViewport } from './virtual'
import { toXlsx } from './xlsx'

const ROW_HEIGHT = 26
const COLUMN_WIDTH = 190
const INDEX_WIDTH = 64
const MIN_COLUMN_WIDTH = 60

interface ResultGridProps {
    columns: Column[]
    rows: unknown[][]
    // changes whenever rows are appended to the (mutable) rows array
    rowCount: number
    pageSize: number
}

interface Sort {
    column: number
    descending: boolean
}

function download(name: string, type: string, content: string | ArrayBuffer) {
    const url = URL.createObjectURL(new Blob([content], { type }))
    const link = document.createElement('a')
    link.href = url
    link.download = name
    link.click()
    URL.revokeObjectURL(url)
}

// Memoized, as the panel around it renders on every change of the workbench state
const cell = { px: 1, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap', flexShrink: 0 }

interface RowProps {
    row: unknown[]
    rowIndex: number
    // position shown in the first column
    number: number
    top: number
    columnCount: number
    widths: Record<number, number>
    selectedColumn: number | undefined
    onSelect: (selection: { row: number; column: number }) => void
}

// Memoized, so that scrolling renders only the rows that enter the view, not every cell again.
const Row = memo(({ row, rowIndex, number, top, columnCount, widths, selectedColumn, onSelect }: RowProps) => (
    <Box
        sx={{
            display: 'flex',
            position: 'absolute',
            top,
            height: ROW_HEIGHT,
            lineHeight: `${ROW_HEIGHT}px`,
            width: '100%',
            borderBottom: 1,
            borderColor: 'divider',
            bgcolor: selectedColumn !== undefined ? 'action.hover' : undefined,
        }}
    >
        <Box sx={{ ...cell, width: INDEX_WIDTH, color: 'text.secondary' }}>{number}</Box>
        {Array.from({ length: columnCount }, (_, column) => {
            const value = row[column]
            const isNull = value === null || value === undefined
            return (
                <Box
                    key={column}
                    onClick={() => onSelect({ row: rowIndex, column })}
                    sx={{
                        ...cell,
                        width: widths[column] ?? COLUMN_WIDTH,
                        color: isNull ? 'text.disabled' : undefined,
                        fontStyle: isNull ? 'italic' : undefined,
                        textAlign: typeof value === 'number' ? 'right' : undefined,
                        outline: selectedColumn === column ? '2px solid' : undefined,
                        outlineColor: 'secondary.main',
                        outlineOffset: -2,
                    }}
                >
                    {cellText(value)}
                </Box>
            )
        })}
    </Box>
))
Row.displayName = 'Row'

export const ResultGrid = memo(({ columns, rows, rowCount, pageSize }: ResultGridProps) => {
    const { showSnackbar } = useSnackbar()
    const viewport = useViewport<HTMLDivElement>()
    // widths the user dragged columns to, by column index
    const [widths, setWidths] = useState<Record<number, number>>({})
    const [sort, setSort] = useState<Sort | null>(null)
    const [filters, setFilters] = useState<Record<number, string>>({})
    const [page, setPage] = useState(0)
    const [selected, setSelected] = useState<{ row: number; column: number } | null>(null)
    const deferredFilters = useDeferredValue(filters)

    // Indexes into rows after filtering and sorting, or null when rows are shown as they
    // arrived, so that appending pages to a large unfiltered result costs nothing here.
    // Sorting is kept apart from filtering, so that typing in a filter does not sort again.
    const sorted = useMemo(() => {
        if (!sort) {
            return null
        }
        const indexes = Array.from({ length: rowCount }, (_, index) => index)
        const direction = sort.descending ? -1 : 1
        return indexes.sort((a, b) => {
            const left = rows[a][sort.column]
            const right = rows[b][sort.column]
            const nullOrder = (left ?? null) === null || (right ?? null) === null
            // nulls sort last regardless of direction
            return nullOrder ? compareCells(left, right) : direction * compareCells(left, right)
        })
    }, [rows, rowCount, sort])
    const view = useMemo(() => {
        const active = Object.entries(deferredFilters)
            .filter(([, text]) => text)
            .map(([column, text]) => [Number(column), text.toLowerCase()] as const)
        if (active.length === 0) {
            return sorted
        }
        const matches = (i: number) =>
            active.every(([column, text]) => cellText(rows[i][column]).toLowerCase().includes(text))
        if (sorted) {
            return sorted.filter(matches)
        }
        const indexes: number[] = []
        for (let i = 0; i < rowCount; i++) {
            if (matches(i)) {
                indexes.push(i)
            }
        }
        return indexes
    }, [rows, rowCount, sorted, deferredFilters])

    const viewLength = view ? view.length : rowCount
    const rowIndexAt = (position: number) => (view ? view[position] : position)
    const pageCount = Math.max(1, Math.ceil(viewLength / pageSize))
    const currentPage = Math.min(page, pageCount - 1)
    const pageStart = currentPage * pageSize
    const pageLength = Math.min(pageSize, viewLength - pageStart)

    const { first, last } = viewport.range(ROW_HEIGHT, pageLength)
    const visible = []
    for (let i = first; i < last; i++) visible.push(i)

    const names = columns.map((column) => column.name)
    const viewRows = () => (view ? view.map((index) => rows[index]) : rows.slice(0, rowCount))
    const selectedRow = selected ? rows[selected.row] : undefined

    const copy = (text: string, what: string) =>
        navigator.clipboard.writeText(text).then(
            () => showSnackbar(`${what} copied`, 'success'),
            () => showSnackbar('Clipboard is not available', 'error')
        )
    const tsv = (data: unknown[][]) => data.map((row) => row.map(cellText).join('\t')).join('\n')
    const copyCell = () => selectedRow && copy(cellText(selectedRow[selected!.column]), 'Cell')

    const toggleSort = (column: number) =>
        setSort((current) =>
            current?.column !== column
                ? { column, descending: false }
                : current.descending
                  ? null
                  : { column, descending: true }
        )

    const exportJson = () =>
        download(
            'result.json',
            'application/json',
            JSON.stringify(
                viewRows().map((row) => Object.fromEntries(names.map((name, i) => [name, row[i]]))),
                null,
                2
            )
        )

    const widthOf = (column: number) => widths[column] ?? COLUMN_WIDTH
    const width = INDEX_WIDTH + columns.reduce((total, _, column) => total + widthOf(column), 0)

    const startColumnResize = (event: React.PointerEvent, column: number) => {
        event.preventDefault()
        event.stopPropagation()
        const startX = event.clientX
        const startWidth = widthOf(column)
        const move = (moveEvent: PointerEvent) =>
            setWidths((state) => ({
                ...state,
                [column]: Math.max(MIN_COLUMN_WIDTH, startWidth + moveEvent.clientX - startX),
            }))
        const stop = () => {
            window.removeEventListener('pointermove', move)
            window.removeEventListener('pointerup', stop)
        }
        window.addEventListener('pointermove', move)
        window.addEventListener('pointerup', stop)
    }

    return (
        <Box sx={{ display: 'flex', flexDirection: 'column', height: '100%', minHeight: 0 }}>
            <Stack direction="row" spacing={1} sx={{ px: 1, py: 0.5, alignItems: 'center', flexShrink: 0 }}>
                <Typography variant="caption" sx={{ flexGrow: 1 }}>
                    {viewLength === rowCount
                        ? rowsText(rowCount)
                        : `${viewLength.toLocaleString()} of ${rowsText(rowCount)}`}
                </Typography>
                <Button size="small" disabled={!selectedRow} onClick={copyCell}>
                    Copy cell
                </Button>
                <Button size="small" disabled={!selectedRow} onClick={() => copy(tsv([selectedRow!]), 'Row')}>
                    Copy row
                </Button>
                <Button size="small" onClick={() => copy(tsv([names, ...viewRows()]), 'Result')}>
                    Copy all
                </Button>
                <Button size="small" onClick={() => download('result.csv', 'text/csv', toCsv(names, viewRows()))}>
                    CSV
                </Button>
                <Button size="small" onClick={exportJson}>
                    JSON
                </Button>
                <Button
                    size="small"
                    onClick={() =>
                        download(
                            'result.xlsx',
                            'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
                            toXlsx(names, viewRows()).buffer as ArrayBuffer
                        )
                    }
                >
                    Excel
                </Button>
            </Stack>
            <Box
                ref={viewport.ref}
                tabIndex={0}
                onScroll={viewport.onScroll}
                onKeyDown={(event) => {
                    if ((event.ctrlKey || event.metaKey) && event.key === 'c' && !window.getSelection()?.toString()) {
                        copyCell()
                    }
                }}
                sx={{ flex: 1, minHeight: 0, overflow: 'auto', fontFamily: 'monospace', fontSize: 12, outline: 'none' }}
            >
                <Box sx={{ width, minWidth: '100%' }}>
                    <Box
                        sx={{
                            display: 'flex',
                            position: 'sticky',
                            top: 0,
                            zIndex: 1,
                            bgcolor: 'background.paper',
                            borderBottom: 1,
                            borderColor: 'divider',
                        }}
                    >
                        <Box sx={{ ...cell, width: INDEX_WIDTH, color: 'text.secondary' }}>#</Box>
                        {columns.map((column, index) => (
                            <Box key={index} sx={{ ...cell, width: widthOf(index), py: 0.5, position: 'relative' }}>
                                <Box
                                    role="separator"
                                    aria-orientation="vertical"
                                    aria-label={`Resize column ${column.name}`}
                                    onPointerDown={(event) => startColumnResize(event, index)}
                                    onDoubleClick={() => setWidths((state) => ({ ...state, [index]: COLUMN_WIDTH }))}
                                    sx={{
                                        position: 'absolute',
                                        top: 0,
                                        bottom: 0,
                                        right: 0,
                                        width: 5,
                                        cursor: 'col-resize',
                                        touchAction: 'none',
                                        borderRight: 1,
                                        borderColor: 'divider',
                                        '&:hover': { bgcolor: 'secondary.main' },
                                    }}
                                />
                                <Box
                                    onClick={() => toggleSort(index)}
                                    title={`${column.name} (${column.type})`}
                                    sx={{ cursor: 'pointer', display: 'flex', alignItems: 'center', gap: 0.5 }}
                                >
                                    <Box
                                        component="span"
                                        sx={{ fontWeight: 700, overflow: 'hidden', textOverflow: 'ellipsis' }}
                                    >
                                        {column.name}
                                    </Box>
                                    {sort?.column === index &&
                                        (sort.descending ? (
                                            <ArrowDownwardIcon sx={{ fontSize: 14 }} />
                                        ) : (
                                            <ArrowUpwardIcon sx={{ fontSize: 14 }} />
                                        ))}
                                </Box>
                                <Box
                                    sx={{
                                        color: 'text.secondary',
                                        fontSize: 11,
                                        overflow: 'hidden',
                                        textOverflow: 'ellipsis',
                                    }}
                                >
                                    {column.type}
                                </Box>
                                <InputBase
                                    placeholder="Filter"
                                    value={filters[index] ?? ''}
                                    onChange={(event) => {
                                        setFilters({ ...filters, [index]: event.target.value })
                                        setPage(0)
                                    }}
                                    inputProps={{ 'aria-label': `Filter ${column.name}` }}
                                    sx={{ fontSize: 12, fontFamily: 'inherit', width: '100%', height: 22 }}
                                />
                            </Box>
                        ))}
                    </Box>
                    <Box sx={{ position: 'relative', height: pageLength * ROW_HEIGHT }}>
                        {visible.map((offset) => {
                            const rowIndex = rowIndexAt(pageStart + offset)
                            return (
                                <Row
                                    key={rowIndex}
                                    row={rows[rowIndex]}
                                    rowIndex={rowIndex}
                                    number={pageStart + offset + 1}
                                    top={offset * ROW_HEIGHT}
                                    columnCount={columns.length}
                                    widths={widths}
                                    selectedColumn={selected?.row === rowIndex ? selected.column : undefined}
                                    onSelect={setSelected}
                                />
                            )
                        })}
                    </Box>
                </Box>
            </Box>
            <TablePagination
                component="div"
                sx={{ flexShrink: 0, borderTop: 1, borderColor: 'divider' }}
                count={viewLength}
                page={currentPage}
                rowsPerPage={pageSize}
                rowsPerPageOptions={[]}
                onPageChange={(_, next) => {
                    setPage(next)
                    viewport.ref.current?.scrollTo({ top: 0 })
                }}
            />
        </Box>
    )
})
ResultGrid.displayName = 'ResultGrid'
