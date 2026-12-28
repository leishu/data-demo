/**
 * 前端 mock 用的最小 .xlsx 生成器（纯 Node 内置 zlib，不引入第三方包）。
 *
 * 对齐后端 ResultExportWriter：顶部高对比水印横幅（合并单元格）+ 打印页眉/页脚 +
 * 文档核心属性 + 隐藏 __watermark 溯源表；金额/小数列写数字单元格并套千分位格式、右对齐，
 * 整数列只右对齐不加千分位。（真实后端还会额外写工作表背景斜向水印图，mock 不生成图片。）
 * 仅用于本地联调看效果，真实导出以 lake-service 为准。
 */
import zlib from 'node:zlib'

const CRC_TABLE = (() => {
  const table = new Uint32Array(256)
  for (let i = 0; i < 256; i++) {
    let c = i
    for (let k = 0; k < 8; k++) c = (c & 1) ? (0xedb88320 ^ (c >>> 1)) : (c >>> 1)
    table[i] = c >>> 0
  }
  return table
})()

function crc32(buf) {
  let c = 0xffffffff
  for (const b of buf) c = CRC_TABLE[(c ^ b) & 0xff] ^ (c >>> 8)
  return (c ^ 0xffffffff) >>> 0
}

function zip(entries) {
  const local = []
  const central = []
  let offset = 0
  for (const [name, text] of entries) {
    const nameBuf = Buffer.from(name, 'utf8')
    const raw = Buffer.from(text, 'utf8')
    const compressed = zlib.deflateRawSync(raw)
    const crc = crc32(raw)
    const head = Buffer.alloc(30)
    head.writeUInt32LE(0x04034b50, 0)
    head.writeUInt16LE(20, 4)
    head.writeUInt16LE(0x0800, 6) // UTF-8 文件名
    head.writeUInt16LE(8, 8) // deflate
    head.writeUInt32LE(crc, 14)
    head.writeUInt32LE(compressed.length, 18)
    head.writeUInt32LE(raw.length, 22)
    head.writeUInt16LE(nameBuf.length, 26)
    local.push(head, nameBuf, compressed)

    const dir = Buffer.alloc(46)
    dir.writeUInt32LE(0x02014b50, 0)
    dir.writeUInt16LE(20, 4)
    dir.writeUInt16LE(20, 6)
    dir.writeUInt16LE(0x0800, 8)
    dir.writeUInt16LE(8, 10)
    dir.writeUInt32LE(crc, 16)
    dir.writeUInt32LE(compressed.length, 20)
    dir.writeUInt32LE(raw.length, 24)
    dir.writeUInt16LE(nameBuf.length, 28)
    dir.writeUInt32LE(offset, 42)
    central.push(dir, nameBuf)
    offset += head.length + nameBuf.length + compressed.length
  }
  const centralBuf = Buffer.concat(central)
  const end = Buffer.alloc(22)
  end.writeUInt32LE(0x06054b50, 0)
  end.writeUInt16LE(entries.length, 8)
  end.writeUInt16LE(entries.length, 10)
  end.writeUInt32LE(centralBuf.length, 12)
  end.writeUInt32LE(offset, 16)
  return Buffer.concat([...local, centralBuf, end])
}

function xml(value) {
  return String(value ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
}

/** Excel 页眉里 & 是格式控制码，需双写；再做 XML 转义 */
function headerXml(value) {
  return xml(String(value ?? '').replace(/&/g, '&&'))
}

function colName(index) {
  let n = index + 1
  let s = ''
  while (n > 0) {
    const r = (n - 1) % 26
    s = String.fromCharCode(65 + r) + s
    n = Math.floor((n - 1) / 26)
  }
  return s
}

const NUMERIC_TYPE = /^(bigint|integer|int|smallint|tinyint|double|real|decimal|numeric|float)/i
const INTEGER_TYPE = /^(bigint|integer|int|smallint|tinyint)/i

function decimalScale(type, rows, columnIndex) {
  let max = 2
  const m = /,\s*(\d+)\s*\)/.exec(type || '')
  if (m) max = Math.max(max, Number(m[1]))
  for (const row of rows) {
    const v = row[columnIndex]
    if (v == null || v === '') continue
    const dot = String(v).indexOf('.')
    if (dot >= 0) max = Math.max(max, String(v).length - dot - 1)
  }
  return Math.min(max, 8)
}

function safeAsDouble(text) {
  const s = String(text).trim().replace(/,/g, '')
  if (!/^[+-]?\d+(\.\d+)?$/.test(s)) return null
  const digits = s.replace(/^[+-]/, '').replace('.', '').replace(/^0+/, '').replace(/0+$/, '')
  const num = Number(s)
  if (!Number.isFinite(num) || digits.length > 15 || Math.abs(num) >= 1e15) return null
  return num
}

function grouped(text, scale) {
  const s = String(text).trim().replace(/,/g, '')
  if (!/^[+-]?\d+(\.\d+)?$/.test(s)) return String(text)
  const negative = s.startsWith('-')
  const [intPart, frac = ''] = s.replace(/^[+-]/, '').split('.')
  const withCommas = intPart.replace(/\B(?=(\d{3})+(?!\d))/g, ',')
  const fracPart = scale > 0 ? '.' + frac.padEnd(scale, '0').slice(0, scale) : ''
  return (negative ? '-' : '') + withCommas + fracPart
}

function stylesXml(scales) {
  const numFmts = scales
    .map((s, i) => `<numFmt numFmtId="${164 + i}" formatCode="#,##0.${'0'.repeat(s)}"/>`)
    .join('')
  const decimalXfs = scales.map((_, i) =>
    `<xf numFmtId="${164 + i}" fontId="0" fillId="0" borderId="0" xfId="0" applyNumberFormat="1" applyAlignment="1"><alignment horizontal="right"/></xf>`
  ).join('')
  return `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
<numFmts count="${scales.length}">${numFmts}</numFmts>
<fonts count="3">
<font><sz val="11"/><name val="Calibri"/></font>
<font><b/><sz val="11"/><name val="Calibri"/></font>
<font><b/><i/><sz val="11"/><color rgb="FF9C0006"/><name val="Calibri"/></font>
</fonts>
<fills count="3"><fill><patternFill patternType="none"/></fill><fill><patternFill patternType="gray125"/></fill><fill><patternFill patternType="solid"><fgColor rgb="FFFFFF00"/><bgColor rgb="FFFFFF00"/></patternFill></fill></fills>
<borders count="1"><border><left/><right/><top/><bottom/><diagonal/></border></borders>
<cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs>
<cellXfs count="${5 + scales.length}">
<xf numFmtId="0" fontId="0" fillId="0" borderId="0" xfId="0"/>
<xf numFmtId="0" fontId="1" fillId="0" borderId="0" xfId="0" applyFont="1" applyAlignment="1"><alignment horizontal="left" vertical="center"/></xf>
<xf numFmtId="0" fontId="1" fillId="0" borderId="0" xfId="0" applyFont="1" applyAlignment="1"><alignment horizontal="right" vertical="center"/></xf>
<xf numFmtId="0" fontId="2" fillId="2" borderId="0" xfId="0" applyFont="1" applyFill="1" applyAlignment="1"><alignment horizontal="left" vertical="center" wrapText="1"/></xf>
${decimalXfs}
<xf numFmtId="0" fontId="0" fillId="0" borderId="0" xfId="0" applyAlignment="1"><alignment horizontal="right"/></xf>
</cellXfs>
</styleSheet>`
}

/**
 * @param {object} opts
 * @param {Array<{name:string,type:string}>} opts.columns
 * @param {Array<Array<string|null>>} opts.rows
 * @param {object|null} opts.watermark {actor,approver,approvalId,exportedAtUtc,requestFp,notice}
 * @param {string} opts.sheetName
 */
export function buildExportXlsx({ columns = [], rows = [], watermark = null, sheetName = 'query' }) {
  const stamp = watermark
    ? `${watermark.notice || ''} | 导出人: ${watermark.actor || ''} | 审批人: ${watermark.approver || ''}` +
      ` | 审批单: ${watermark.approvalId || ''} | 请求指纹: ${watermark.requestFp || ''}` +
      ` | ${watermark.exportedAtUtc || ''} UTC | 行数: ${rows.length}`
    : null
  const headerRow = stamp ? 2 : 1
  const firstDataRow = headerRow + 1
  const lastCol = Math.max(0, columns.length - 1)
  const lastColName = colName(lastCol)

  // 每个小数列按最大小数位取独立 numFmt 样式；4..=小数，末尾=右对齐无格式（整数列复用）
  const decimalScales = [...new Set(
    columns
      .map((c, i) => ({ c, i }))
      .filter(({ c }) => NUMERIC_TYPE.test(c.type || '') && !INTEGER_TYPE.test(c.type || ''))
      .map(({ c, i }) => decimalScale(c.type, rows, i))
  )].sort((a, b) => a - b)
  const decimalStyleIndex = (scale) => 4 + decimalScales.indexOf(scale)
  const rightTextStyle = 4 + decimalScales.length

  const headerCells = columns.map((c, i) =>
    `<c r="${colName(i)}${headerRow}" s="${NUMERIC_TYPE.test(c.type || '') ? 2 : 1}" t="inlineStr"><is><t>${xml(c.name)}</t></is></c>`
  ).join('')

  const bodyRows = rows.map((values, r) => {
    const cells = values.map((value, i) => {
      if (value == null || value === '') return ''
      const ref = `${colName(i)}${firstDataRow + r}`
      const type = columns[i]?.type || ''
      if (NUMERIC_TYPE.test(type)) {
        const integerType = INTEGER_TYPE.test(type)
        const scale = integerType ? 0 : decimalScale(type, rows, i)
        const numeric = safeAsDouble(value)
        if (numeric != null) {
          const style = integerType ? rightTextStyle : decimalStyleIndex(scale)
          return `<c r="${ref}" s="${style}"><v>${numeric}</v></c>`
        }
        const text = integerType ? String(value).trim() : grouped(value, scale)
        return `<c r="${ref}" s="${rightTextStyle}" t="inlineStr"><is><t>${xml(text)}</t></is></c>`
      }
      return `<c r="${ref}" s="0" t="inlineStr"><is><t>${xml(value)}</t></is></c>`
    }).join('')
    return `<row r="${firstDataRow + r}">${cells}</row>`
  }).join('')

  const banner = stamp
    ? `<row r="1" ht="42" customHeight="1">${columns.map((_, i) =>
        i === 0
          ? `<c r="A1" s="3" t="inlineStr"><is><t>${xml(stamp)}</t></is></c>`
          : `<c r="${colName(i)}1" s="3"/>`
      ).join('')}</row>`
    : ''
  const merges = stamp && columns.length > 1
    ? `<mergeCells count="1"><mergeCell ref="A1:${lastColName}1"/></mergeCells>`
    : ''
  const headerFooter = stamp
    ? `<headerFooter><oddHeader>&amp;C${headerXml(stamp)}</oddHeader><oddRight>&amp;C${headerXml(stamp)}</oddRight></headerFooter>`
    : ''
  const cols = columns.length
    ? `<cols><col min="1" max="${columns.length}" width="20" customWidth="1"/></cols>`
    : ''

  const sheet1 = `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
<sheetViews><sheetView workbookViewId="0"><pane ySplit="${headerRow}" topLeftCell="A${firstDataRow}" activePane="bottomLeft" state="frozen"/></sheetView></sheetViews>
${cols}<sheetData>${banner}<row r="${headerRow}">${headerCells}</row>${bodyRows}</sheetData>${merges}${headerFooter}
</worksheet>`

  const entries = [
    ['notice', watermark?.notice || ''],
    ['actor', watermark?.actor || ''],
    ['approver', watermark?.approver || ''],
    ['approval_id', watermark?.approvalId || ''],
    ['exported_at_utc', watermark?.exportedAtUtc || ''],
    ['request_fp', watermark?.requestFp || ''],
    ['rows', String(rows.length)],
    ['columns', String(columns.length)]
  ]
  const sheet2Rows = entries.map(([k, v], i) =>
    `<row r="${i + 2}"><c r="A${i + 2}" t="inlineStr"><is><t>${xml(k)}</t></is></c><c r="B${i + 2}" t="inlineStr"><is><t>${xml(v)}</t></is></c></row>`
  ).join('')
  const sheet2 = `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
<sheetData><row r="1"><c r="A1" t="inlineStr"><is><t>field</t></is></c><c r="B1" t="inlineStr"><is><t>value</t></is></c></row>${sheet2Rows}</sheetData>
</worksheet>`

  const contentTypes = `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">
<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>
<Default Extension="xml" ContentType="application/xml"/>
<Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>
<Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>
<Override PartName="/xl/worksheets/sheet2.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>
<Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/>
<Override PartName="/docProps/core.xml" ContentType="application/vnd.openxmlformats-package.core-properties+xml"/>
</Types>`

  const rels = `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>
<Relationship Id="rId2" Type="http://schemas.openxmlformats.org/package/2006/relationships/metadata/core-properties" Target="docProps/core.xml"/>
</Relationships>`

  const safeName = String(sheetName || 'query').replace(/[\\/?*[\]:]/g, '_').slice(0, 31) || 'query'
  const workbook = `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">
<sheets><sheet name="${xml(safeName)}" sheetId="1" r:id="rId1"/>${stamp ? '<sheet name="__watermark" sheetId="2" state="hidden" r:id="rId2"/>' : ''}</sheets>
</workbook>`

  const workbookRels = `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>
${stamp ? '<Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet2.xml"/>' : ''}
<Relationship Id="rId3" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/>
</Relationships>`

  const core = `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<cp:coreProperties xmlns:cp="http://schemas.openxmlformats.org/package/2006/metadata/core-properties" xmlns:dc="http://purl.org/dc/elements/1.1/" xmlns:dcterms="http://purl.org/dc/terms/" xmlns:dcmitype="http://purl.org/dc/dcmitype/" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance">
<dc:creator>${xml(watermark?.actor || '')}</dc:creator>
<dc:title>${xml('Lakehouse 授权导出 ' + (watermark?.approvalId || ''))}</dc:title>
<dc:subject>${xml(watermark?.notice || '')}</dc:subject>
<cp:keywords>${xml(`approval=${watermark?.approvalId || ''};actor=${watermark?.actor || ''};approver=${watermark?.approver || ''};fp=${watermark?.requestFp || ''}`)}</cp:keywords>
<dc:description>${xml(stamp || '')}</dc:description>
</cp:coreProperties>`

  const files = [
    ['[Content_Types].xml', contentTypes],
    ['_rels/.rels', rels],
    ['docProps/core.xml', core],
    ['xl/workbook.xml', workbook],
    ['xl/_rels/workbook.xml.rels', workbookRels],
    ['xl/styles.xml', stylesXml(decimalScales)],
    ['xl/worksheets/sheet1.xml', sheet1]
  ]
  if (stamp) files.push(['xl/worksheets/sheet2.xml', sheet2])
  return zip(files)
}
