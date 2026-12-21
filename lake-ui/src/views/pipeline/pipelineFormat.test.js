import { describe, expect, it } from 'vitest'
import {
  cellSummary,
  cellSummaryLines,
  cellTimeRangeLines,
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
  residualReasons,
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

  it('statusLabel 在混合态下 UNKNOWN 优先于后面的 NO_DATA，不显示成无数据', () => {
    expect(statusLabel({
      cells: [
        { layer: 'LANDING', status: 'UNKNOWN' },
        { layer: 'ODS', status: 'NO_DATA' },
        { layer: 'DWD', status: 'NO_DATA' },
        { layer: 'ADS', status: 'NO_DATA' }
      ]
    })).toBe('未扫描')
    expect(statusLabel({
      cells: [
        { layer: 'LANDING', status: 'UNKNOWN', reason: '读取落地区失败: Permission denied' },
        { layer: 'ODS', status: 'NO_DATA' },
        { layer: 'DWD', status: 'NO_DATA' },
        { layer: 'ADS', status: 'NO_DATA' }
      ]
    })).toBe('读取失败')
    expect(statusLabel({
      cells: [
        { layer: 'LANDING', status: 'OK' },
        { layer: 'ODS', status: 'UNKNOWN' },
        { layer: 'DWD', status: 'NO_DATA' },
        { layer: 'ADS', status: 'NO_DATA' }
      ]
    })).toBe('ODS 读不到')
    // 只有 OK/NO_DATA 混合、没有任何 UNKNOWN 层时仍按最后一个非 OK 层报「无数据」
    expect(statusLabel({
      cells: [
        { layer: 'LANDING', status: 'OK' },
        { layer: 'ODS', status: 'NO_DATA' }
      ]
    })).toBe('无数据')
    // 空 cells 不应误报「完成」
    expect(statusLabel({ cells: [] })).toBe('—')
  })

  it('statusLabel 指出最后一个非 OK 的层与状态，未来日优先', () => {
    expect(statusLabel({ future: true, cells: [] })).toBe('未来')
    expect(statusLabel({ cells: [{ layer: 'LANDING', status: 'UNKNOWN' }] })).toBe('未扫描')
    expect(statusLabel({
      cells: [{ layer: 'LANDING', status: 'UNKNOWN', reason: '读取落地区失败: Permission denied' }]
    })).toBe('读取失败')
    expect(statusLabel({
      cells: [
        { layer: 'LANDING', status: 'OK' },
        { layer: 'DWD', status: 'MISSING' }
      ]
    })).toBe('DWD 断链')
    expect(statusLabel({
      cells: [
        { layer: 'LANDING', status: 'OK' },
        { layer: 'ODS', status: 'OK' },
        { layer: 'DWD', status: 'PARTIAL' },
        { layer: 'ADS', status: 'PARTIAL' }
      ]
    })).toBe('DWD/ADS 有残差')
    expect(statusLabel({
      cells: [
        { layer: 'LANDING', status: 'OK' },
        { layer: 'ODS', status: 'OK' },
        { layer: 'DWD', status: 'MISSING' },
        { layer: 'ADS', status: 'PARTIAL' }
      ]
    })).toBe('DWD 断链')
    expect(statusLabel({
      cells: [
        { layer: 'LANDING', status: 'OK' },
        { layer: 'ODS', status: 'OK' },
        { layer: 'DWD', status: 'OK' },
        { layer: 'ADS', status: 'OK' }
      ]
    })).toBe('完成')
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

  it('cellSummary 按层输出口径文案并拆成多行', () => {
    expect(cellSummary({ layer: 'DWD', rows: 12 })).toBe('12 行')
    expect(cellSummaryLines({ layer: 'ODS', ingestRows: 10, bizRows: null, batches: 1 })).toEqual([
      '投递日入湖 10 行 · 1 批',
      '业务日口径未取到'
    ])
    expect(cellSummaryLines({
      layer: 'ODS',
      ingestRows: 2056,
      batches: 1,
      bizRows: 2058,
      distinctOrders: 2000
    })).toEqual([
      '投递日入湖 2,056 行 · 1 批',
      '业务日事件 2,058 行 · 2,000 单'
    ])
    expect(cellSummary({
      layer: 'LANDING',
      status: 'UNKNOWN',
      reason: '读取落地区失败: Permission denied'
    })).toBe('读取失败 · 读取落地区失败: Permission denied')
    expect(cellSummary({ layer: 'LANDING', files: 2, bytes: 2048, ready: false }))
      .toBe('2 文件 · 2.0 KB · 未就绪')
    expect(cellSummaryLines({
      layer: 'ADS',
      rows: 100,
      orderCnt: 1694,
      gmv: 857480.72
    })).toEqual([
      'gold 100 行',
      '订单 1,694 单',
      'GMV 857,480.72'
    ])
  })

  it('UTC 日期坐标加减不受浏览器时区影响', () => {
    expect(dayOffset('2026-12-10', -13)).toBe('2026-11-27')
    expect(monthBounds('2026-12-10')).toEqual({ from: '2026-12-01', to: '2026-12-31' })
    expect(monthBounds('2026-02-10')).toEqual({ from: '2026-02-01', to: '2026-02-28' })
    expect(utcDayStart(Date.parse('2026-12-10T23:30:00Z'))).toBe(Date.parse('2026-12-10T00:00:00Z'))
    expect(fmtLag(2 * 86400000 + 3 * 3600000)).toBe('2d 3h')
  })

  it('residualReasons 解释已入湖未处理与下游封顶', () => {
    const day = {
      cells: [
        { layer: 'LANDING', status: 'OK' },
        { layer: 'ODS', status: 'OK', lastTimeMs: 2000 },
        { layer: 'DWD', status: 'PARTIAL', rows: 3, lastTimeMs: 1000 },
        { layer: 'ADS', status: 'PARTIAL', rows: 3 }
      ],
      reconcile: { lateMissing: 1776, staleMissing: 0, goldOrderCntDelta: 0, goldGmvDelta: 0 }
    }
    const reasons = residualReasons(day)
    const dwd = reasons.find((reason) => reason.layer === 'DWD')
    const ads = reasons.find((reason) => reason.layer === 'ADS')
    expect(dwd?.text).toContain('1,776')
    expect(dwd?.text).toContain('已入湖未 transform')
    expect(ads?.text).toContain('上游 DWD/ODS 有缺口')
  })

  it('residualReasons 区分 staleMissing 与恒等式残差，正常日不产生原因', () => {
    const stale = residualReasons({
      cells: [
        { layer: 'DWD', status: 'PARTIAL', rows: 10, lastTimeMs: 2000 },
        { layer: 'ADS', status: 'PARTIAL', rows: 3 }
      ],
      reconcile: { lateMissing: 0, staleMissing: 5, goldOrderCntDelta: -2, goldGmvDelta: 0.12 }
    })
    expect(stale.some((reason) => reason.layer === 'DWD' && reason.text.includes('staleMissing'))).toBe(true)
    const adsText = stale.filter((reason) => reason.layer === 'ADS').map((reason) => reason.text).join(' ')
    expect(adsText).toContain('恒等式 1')
    expect(adsText).toContain('恒等式 2')

    expect(
      residualReasons({
        cells: [
          { layer: 'LANDING', status: 'OK' },
          { layer: 'ODS', status: 'OK', lastTimeMs: 3000 },
          { layer: 'DWD', status: 'OK', rows: 10, lastTimeMs: 1000 },
          { layer: 'ADS', status: 'OK', rows: 3 }
        ],
        reconcile: { lateMissing: 0, staleMissing: 0, goldOrderCntDelta: 0, goldGmvDelta: 0 }
      })
    ).toEqual([])
  })

  it('residualReasons 对迟到未处理指出入湖晚于上次写入并给出重跑建议', () => {
    const reasons = residualReasons({
      cells: [
        { layer: 'ODS', status: 'OK', lastTimeMs: 1000 },
        {
          layer: 'DWD',
          status: 'PARTIAL',
          rows: 1780,
          firstTimeMs: 500,
          lastTimeMs: 1500,
          lastUpdatedMs: 1500
        },
        { layer: 'ADS', status: 'PARTIAL', rows: 100 }
      ],
      reconcile: { lateMissing: 220, staleMissing: 0, goldOrderCntDelta: 0, goldGmvDelta: 0 }
    })
    const dwd = reasons.find((reason) => reason.layer === 'DWD')
    expect(dwd?.text).toContain('220')
    expect(dwd?.text).toContain('之后才入湖')
    expect(dwd?.text).toContain('重跑本日 transform/回填')
    const ads = reasons.find((reason) => reason.layer === 'ADS')
    expect(ads?.text).toContain('gold 自身已平')
  })

  it('cellTimeRangeLines 把首末拆成两行，单时刻仍只返回一行', () => {
    const range = cellTimeRangeLines({
      layer: 'DWD',
      firstTimeMs: Date.parse('2026-12-17T02:03:00Z'),
      lastTimeMs: Date.parse('2026-12-18T07:45:00Z')
    })
    expect(range).toHaveLength(2)
    expect(range[0]).toMatch(/^首 /)
    expect(range[1]).toMatch(/^近 /)
    expect(
      cellTimeRangeLines({
        layer: 'DWD',
        firstTimeMs: Date.parse('2026-12-17T02:03:00Z'),
        lastTimeMs: Date.parse('2026-12-17T02:03:00Z')
      })
    ).toHaveLength(1)
  })

  it('extractCommand 取最后一条 bin/ 命令行', () => {
    expect(extractCommand('原因说明\nbin/dev-batch.sh --job ingest\nbin/dev-batch.sh --job transform'))
      .toBe('bin/dev-batch.sh --job transform')
    expect(extractCommand('没有命令')).toBe('')
  })
})
