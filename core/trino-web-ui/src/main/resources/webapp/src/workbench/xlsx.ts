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
const EXCEL_MAX_ROWS = 1_048_576

const CRC_TABLE = Array.from({ length: 256 }, (_, n) => {
    let c = n
    for (let k = 0; k < 8; k++) c = c & 1 ? 0xedb88320 ^ (c >>> 1) : c >>> 1
    return c >>> 0
})

export function crc32(bytes: Uint8Array): number {
    let crc = 0xffffffff
    for (const byte of bytes) crc = CRC_TABLE[(crc ^ byte) & 0xff] ^ (crc >>> 8)
    return (crc ^ 0xffffffff) >>> 0
}

// ponytail: entries are stored uncompressed, so files are larger than Excel would write them;
// deflate them with CompressionStream if export size matters
function zip(files: [string, string][]): Uint8Array {
    const encoder = new TextEncoder()
    const parts: Uint8Array[] = []
    const central: Uint8Array[] = []
    let offset = 0
    const header = (signature: number, size: number) => {
        const view = new DataView(new ArrayBuffer(size))
        view.setUint32(0, signature, true)
        return view
    }
    for (const [name, content] of files) {
        const nameBytes = encoder.encode(name)
        const data = encoder.encode(content)
        const crc = crc32(data)
        // version 2.0, UTF-8 names, no compression
        const fields = (view: DataView, at: number) => {
            view.setUint16(at, 20, true)
            view.setUint16(at + 2, 0x0800, true)
            view.setUint32(at + 10, crc, true)
            view.setUint32(at + 14, data.length, true)
            view.setUint32(at + 18, data.length, true)
            view.setUint16(at + 22, nameBytes.length, true)
        }
        const local = header(0x04034b50, 30)
        fields(local, 4)
        const entry = header(0x02014b50, 46)
        entry.setUint16(4, 20, true)
        fields(entry, 6)
        entry.setUint32(42, offset, true)
        parts.push(new Uint8Array(local.buffer), nameBytes, data)
        central.push(new Uint8Array(entry.buffer), nameBytes)
        offset += 30 + nameBytes.length + data.length
    }
    const centralSize = central.reduce((size, part) => size + part.length, 0)
    const end = header(0x06054b50, 22)
    end.setUint16(8, files.length, true)
    end.setUint16(10, files.length, true)
    end.setUint32(12, centralSize, true)
    end.setUint32(16, offset, true)
    const all = [...parts, ...central, new Uint8Array(end.buffer)]
    const result = new Uint8Array(all.reduce((size, part) => size + part.length, 0))
    let position = 0
    for (const part of all) {
        result.set(part, position)
        position += part.length
    }
    return result
}

const escapeXml = (text: string) =>
    text
        // characters that XML 1.0 cannot represent
        // eslint-disable-next-line no-control-regex
        .replace(/[\u0000-\u0008\u000b\u000c\u000e-\u001f\ufffe\uffff]/g, '')
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')

function cell(value: unknown): string {
    if (value === null || value === undefined) return '<c/>'
    if (typeof value === 'number' && Number.isFinite(value)) return `<c><v>${value}</v></c>`
    if (typeof value === 'boolean') return `<c t="b"><v>${value ? 1 : 0}</v></c>`
    // everything else, including integers too large for a double, is kept as exact text
    const text = typeof value === 'object' ? JSON.stringify(value) : String(value)
    // a cell holds at most 32767 characters
    return `<c t="inlineStr"><is><t xml:space="preserve">${escapeXml(text.slice(0, 32767))}</t></is></c>`
}

const XML = '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
const NS = 'http://schemas.openxmlformats.org'

/** Writes a single-sheet Excel workbook. Rows beyond the Excel sheet limit are left out. */
export function toXlsx(columns: string[], rows: unknown[][]): Uint8Array {
    const sheetRows = [columns, ...rows.slice(0, EXCEL_MAX_ROWS - 1)].map(
        (row) => `<row>${row.map(cell).join('')}</row>`
    )
    return zip([
        [
            '[Content_Types].xml',
            `${XML}<Types xmlns="${NS}/package/2006/content-types">` +
                '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>' +
                '<Default Extension="xml" ContentType="application/xml"/>' +
                '<Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>' +
                '<Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>' +
                '</Types>',
        ],
        [
            '_rels/.rels',
            `${XML}<Relationships xmlns="${NS}/package/2006/relationships">` +
                `<Relationship Id="rId1" Type="${NS}/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>` +
                '</Relationships>',
        ],
        [
            'xl/workbook.xml',
            `${XML}<workbook xmlns="${NS}/spreadsheetml/2006/main" xmlns:r="${NS}/officeDocument/2006/relationships">` +
                '<sheets><sheet name="Result" sheetId="1" r:id="rId1"/></sheets></workbook>',
        ],
        [
            'xl/_rels/workbook.xml.rels',
            `${XML}<Relationships xmlns="${NS}/package/2006/relationships">` +
                `<Relationship Id="rId1" Type="${NS}/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>` +
                '</Relationships>',
        ],
        [
            'xl/worksheets/sheet1.xml',
            `${XML}<worksheet xmlns="${NS}/spreadsheetml/2006/main"><sheetData>${sheetRows.join('')}</sheetData></worksheet>`,
        ],
    ])
}
