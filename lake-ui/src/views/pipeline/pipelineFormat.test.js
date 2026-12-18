import { describe, expect, it } from 'vitest'
import {
  cellSummary,
  dayOffset,
  dqClass,
  dqGlyph,
  extractCommand,
  fmtBytes,
  fmtLag,
  fmtMoney,
  fmtNum,
  fmtSigned,
  fmtSignedMoney,
  monthBounds,
  overallStatus,
  statusClass,
  statusGlyph,
  statusLabel,
  statusText,
  statusType,
  utcDayStart
} from './pipelineFormat.js'

describe('pipelineFormat 展示与状态口径', () => {
  it('overallStatus 按服务端优先级归约（MISSING > PARTIAL > 全 OK > 全 NO_DATA > UNKNOWN）', () => {
    expect(overallStatus({ cells: [{ status: 'OK' }, { status: 'MISSING' }] })).toBe('MISSING')
    expect(overallStatus({ cells: [{ status: 'NO_DATA' }, { status: 'PARTIAL' }] })).toBe('PARTIAL')
    expect(overallStatus({ cells: [{ status: 'OK' }, { status: 'OK' }] })).toBe('OK')
    expect(overallStatus({ cells: [{ status: 'NO_DATA' }, { status: 'NO_DATA' }] })).toBe('NO_DATA')
    expect(overallStatus({ cells: [{ status: 'NO_DATA' }, { status: 'OK' }] })).toBe('UNKNOWN')
    expect(overallStatus({ cells: [] })).toBe('UNKNOWN')
  })

  it('statusLabel 指出最后一个非 OK 的层与状态，未来日优先', () => {
    expect(statusLabel({ future: true, cells: [] })).toBe('未来')
    expect(statusLabel({ cells: [{ layer: 'LANDING', status: 'UNKNOWN' }] })).toBe('未扫描')
    expect(statusLabel({
      cells: [
        { layer: 'LANDING', status: 'OK' },
        { layer: 'DWD', status: 'MISSING' }
      ]
    })).toBe('DWD 断链')
  })

  it('状态映射与样式类保持一致', () => {
    expect(statusText('PARTIAL')).toBe('有残差')
    expect(statusType('OK')).toBe('success')
    expect(statusType('MISSING')).toBe('danger')
    expect(statusClass('NO_DATA')).toBe('is-nodata')
    expect(statusGlyph('OK')).toBe('✓')
    expect(dqGlyph({ dq: { status: 'WARN' } })).toBe('!')
    expect(dqClass({ dq: { status: 'ERROR' } })).toBe('sig-err')
  })

  it('数字与金额格式化处理空值、非数字和符号', () => {
    expect(fmtNum(null)).toBe('—')
    expect(fmtNum('abc')).toBe('abc')
    expect(fmtBytes(0)).toBe('0 B')
    expect(fmtBytes(1536)).toBe('1.5 KB')
    expect(fmtMoney(1234.5)).toBe('1,234.50')
    expect(fmtSigned(3)).toBe('+3')
    expect(fmtSignedMoney(-2.5)).toBe('-2.50')
  })

  it('cellSummary 按层输出口径文案', () => {
    expect(cellSummary({ layer: 'DWD', rows: 12 })).toBe('12 行')
    expect(cellSummary({ layer: 'ODS', ingestRows: 10, bizRows: null, batches: 1 }))
      .toContain('业务日口径未取到')
    expect(cellSummary({ layer: 'LANDING', files: 2, bytes: 2048, ready: false }))
      .toBe('2 文件 · 2.0 KB · 未就绪')
  })

  it('UTC 日期坐标加减不受浏览器时区影响', () => {
    expect(dayOffset('2026-12-10', -13)).toBe('2026-11-27')
    expect(monthBounds('2026-12-10')).toEqual({ from: '2026-12-01', to: '2026-12-31' })
    expect(monthBounds('2026-02-10')).toEqual({ from: '2026-02-01', to: '2026-02-28' })
    expect(utcDayStart(Date.parse('2026-12-10T23:30:00Z'))).toBe(Date.parse('2026-12-10T00:00:00Z'))
    expect(fmtLag(2 * 86400000 + 3 * 3600000)).toBe('2d 3h')
  })

  it('extractCommand 取最后一条 bin/ 命令行', () => {
    expect(extractCommand('原因说明\nbin/dev-batch.sh --job ingest\nbin/dev-batch.sh --job transform'))
      .toBe('bin/dev-batch.sh --job transform')
    expect(extractCommand('没有命令')).toBe('')
  })
})
