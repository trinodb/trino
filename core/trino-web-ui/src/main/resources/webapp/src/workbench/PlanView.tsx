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
import { Box, Chip, Stack, Typography } from '@mui/material'
import { formatCount, formatDataSize } from '../utils/utils'
import { estimateOf, PlanNode, PlanStage } from './plan'

// descriptor entries the optimizer leaves empty carry no information
const describe = (node: PlanNode) =>
    Object.entries(node.descriptor ?? {})
        .filter(([, value]) => value !== '' && value !== '[]')
        .map(([key, value]) => `${key}: ${value}`)
        .join(' · ')

const Operator = ({ node }: { node: PlanNode }) => {
    const rows = estimateOf(node, 'outputRowCount')
    const size = estimateOf(node, 'outputSizeInBytes')
    const descriptor = describe(node)
    return (
        <Box sx={{ mt: 0.5 }}>
            <Box
                component="details"
                sx={{ border: 1, borderColor: 'divider', borderRadius: 1, bgcolor: 'background.paper' }}
            >
                <Box component="summary" sx={{ cursor: 'pointer', px: 1, py: 0.25, fontSize: 12 }}>
                    <Box component="span" sx={{ fontWeight: 700 }}>
                        {node.name}
                    </Box>
                    {rows !== undefined && (
                        <Box component="span" sx={{ color: 'text.secondary', ml: 1 }}>
                            ~{rows < 1000 ? Math.round(rows) : formatCount(rows)} rows
                            {size !== undefined && ` · ${formatDataSize(size)}`}
                        </Box>
                    )}
                    {descriptor && (
                        <Box
                            component="span"
                            sx={{ color: 'text.secondary', ml: 1, fontFamily: 'monospace', fontSize: 11 }}
                        >
                            {descriptor}
                        </Box>
                    )}
                </Box>
                <Box
                    sx={{
                        px: 1,
                        pb: 0.5,
                        fontFamily: 'monospace',
                        fontSize: 11,
                        whiteSpace: 'pre-wrap',
                        color: 'text.secondary',
                    }}
                >
                    {[
                        `Outputs: ${(node.outputs ?? []).map((output) => `${output.name} ${output.type}`).join(', ') || 'none'}`,
                        ...(node.details ?? []),
                    ].join('\n')}
                </Box>
            </Box>
            {node.children?.length > 0 && (
                // the left border draws the edge from an operator to its inputs
                <Box sx={{ ml: 1.5, pl: 1.5, borderLeft: 2, borderColor: 'divider' }}>
                    {node.children.map((child) => (
                        <Operator key={child.id} node={child} />
                    ))}
                </Box>
            )}
        </Box>
    )
}

/** The distributed plan of a statement: one card per stage, each holding its tree of operators. */
export const PlanView = ({ stages }: { stages: PlanStage[] }) => (
    <Box sx={{ p: 1, overflow: 'auto', flex: 1, minHeight: 0, bgcolor: 'background.default' }}>
        {stages.map((stage) => (
            <Box key={stage.id} sx={{ mb: 1, p: 1, border: 1, borderColor: 'divider', borderRadius: 1 }}>
                <Stack direction="row" spacing={1} sx={{ alignItems: 'center' }}>
                    <Chip size="small" color="secondary" label={`Stage ${stage.id}`} />
                    <Typography variant="caption" color="text.secondary">
                        {stage.operators} operator{stage.operators === 1 ? '' : 's'}
                        {stage.sources.length > 0 && ` · reads from stage ${stage.sources.join(', ')}`}
                    </Typography>
                </Stack>
                <Operator node={stage.root} />
            </Box>
        ))}
    </Box>
)
