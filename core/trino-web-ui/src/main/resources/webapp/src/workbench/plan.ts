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
export interface PlanEstimate {
    outputRowCount: number | string
    outputSizeInBytes: number | string
    cpuCost: number | string
    memoryCost: number | string
    networkCost: number | string
}

export interface PlanNode {
    id: string
    name: string
    descriptor: Record<string, string>
    outputs: { name: string; type: string }[]
    details: string[]
    estimates: PlanEstimate[]
    children: PlanNode[]
}

export interface PlanStage {
    id: string
    root: PlanNode
    // stages whose output this stage reads
    sources: string[]
    operators: number
}

export const explainStatement = (sql: string) => `EXPLAIN (TYPE DISTRIBUTED, FORMAT JSON) ${sql}`

/** Parses the output of EXPLAIN (TYPE DISTRIBUTED, FORMAT JSON): a map of stage id to its operator tree. */
export function parsePlan(json: string): PlanStage[] {
    const fragments = JSON.parse(json) as Record<string, PlanNode>
    return Object.entries(fragments)
        .map(([id, root]) => {
            const sources: string[] = []
            let operators = 0
            const visit = (node: PlanNode) => {
                operators++
                if (node.name === 'RemoteSource') {
                    sources.push(...(node.descriptor?.sourceFragmentIds?.match(/\d+/g) ?? []))
                }
                node.children?.forEach(visit)
            }
            visit(root)
            return { id, root, sources, operators }
        })
        .sort((a, b) => Number(a.id) - Number(b.id))
}

/** The estimate as a finite number, or undefined when the optimizer has none (reported as "NaN"). */
export function estimateOf(node: PlanNode, key: keyof PlanEstimate): number | undefined {
    const value = Number(node.estimates?.[0]?.[key])
    return Number.isFinite(value) ? value : undefined
}
