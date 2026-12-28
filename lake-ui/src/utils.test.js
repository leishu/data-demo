import { describe, expect, it } from 'vitest'
import { formatDecimalText, formatNumericCell, isGroupedNumericType, isIntegerType, isNumericType } from './utils.js'

describe('数值展示口径', () => {
  it('数值列加千分位并按字符串保留全部小数位', () => {
    expect(formatDecimalText('1234567.8')).toBe('1,234,567.8')
    expect(formatDecimalText('1234567.89')).toBe('1,234,567.89')
    expect(formatDecimalText('98765432101234567890123456.78'))
      .toBe('98,765,432,101,234,567,890,123,456.78')
    expect(formatDecimalText('-1234')).toBe('-1,234')
    expect(formatDecimalText('123')).toBe('123')
  })

  it('非数字或空值原样返回，不误加千分位', () => {
    expect(formatDecimalText('2026-12-22')).toBe('2026-12-22')
    expect(formatDecimalText('N/A')).toBe('N/A')
    expect(formatDecimalText('')).toBe('')
    expect(formatDecimalText(null)).toBe('')
  })

  it('数值类型与后端 ResultExportWriter 同口径', () => {
    expect(isNumericType('decimal(18,2)')).toBe(true)
    expect(isNumericType('BIGINT')).toBe(true)
    expect(isNumericType('varchar')).toBe(false)
    expect(isNumericType('date')).toBe(false)
    expect(isIntegerType('BIGINT')).toBe(true)
    expect(isIntegerType('integer')).toBe(true)
    expect(isIntegerType('decimal(18,2)')).toBe(false)
  })

  it('只有金额/小数列加千分位，整数计数列原样显示', () => {
    expect(isGroupedNumericType('decimal(18,2)')).toBe(true)
    expect(isGroupedNumericType('double')).toBe(true)
    expect(isGroupedNumericType('bigint')).toBe(false)
    expect(formatNumericCell('1727', 'bigint')).toBe('1727')
    expect(formatNumericCell('1234567', 'integer')).toBe('1234567')
    expect(formatNumericCell('887024.27', 'decimal(18,2)')).toBe('887,024.27')
    expect(formatNumericCell('2026-12-22', 'date')).toBe('2026-12-22')
    expect(formatNumericCell(null, 'decimal(18,2)')).toBe('')
  })
})
