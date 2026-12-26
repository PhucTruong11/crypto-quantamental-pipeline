import { expect, test } from 'vitest'
import { createElement } from 'react'
import { renderToStaticMarkup } from 'react-dom/server'
import { Compare, Defi, Screener, Sectors, comparePrices, metricTotal, parsePresets } from './Research'
import type { Bar, PageProps } from './types'

const bars = [
  { symbol: 'A', day: '2024-02-28', close: 4 },
  { symbol: 'B', day: '2024-03-01', close: 10 },
  { symbol: 'A', day: '2024-03-01', close: 6 },
  { symbol: 'A', day: '2024-02-29', close: 8 },
  { symbol: 'B', day: '2024-02-28', close: 20 },
] as Bar[]

test('saved filters retain valid sorts without accepting stale column IDs or malformed preferences', () => {
  const preset = { name: 'My list', search: '', sector: 'DeFi', status: 'PARTIAL', watched: true,
    sorting: [{ id: 'score', desc: true }, { id: 'symbol', desc: false }] }
  expect(parsePresets('[')).toEqual([])
  expect(parsePresets('{}')).toEqual([])
  expect(parsePresets(JSON.stringify([null, { ...preset, watched: 'true' }, { ...preset, status: 'obsolete' },
    { ...preset, sorting: [{ id: 'removed', desc: true }] }, { ...preset, sorting: [null] },
    preset, preset]))).toEqual([preset])
})

test('missing UTC closes break every line and only the affected daily returns', () => {
  const { dates, series } = comparePrices(bars, ['A', 'B'], '2024-03-01', 2)
  expect(dates).toEqual(['2024-02-28', '2024-02-29', '2024-03-01'])
  expect(series[0].values).toEqual([0, null, 0.5])
  expect(series[0].drawdown).toBe(-0.25)
  expect(series[0].volatility).toBeCloseTo(1.25 / Math.sqrt(2))
  expect(series[1].values).toEqual([0, null, -0.5])
  expect(series[1].drawdown).toBeNull()
  expect(series[1].volatility).toBeNull()
  expect(series[1].days).toBe(0)
})

test('a missing or invalid endpoint never shifts the baseline', () => {
  const missing = comparePrices(bars, ['A', 'B'], '2024-03-01', 1)
  expect(missing.ready).toBe(false)
  expect(missing.series[1].change).toBeNull()
  const zero = comparePrices([...bars, {...bars[1], day: '2024-03-02', close: 0}], ['B'], '2024-03-02', 1)
  expect(zero.ready).toBe(false)
})

test('DeFi coverage includes real zeros and excludes absent values', () => {
  expect(metricTotal([null, 0, null])).toEqual({ total: 0, count: 1 })
  expect(metricTotal([null])).toEqual({ total: null, count: 0 })
  expect(metricTotal([null, 1, 2])).toEqual({ total: 3, count: 2 })
})

test('research screens respect sector ranks, partial inputs and independent DeFi dates', () => {
  const day = '2024-03-01'
  const asset = { sector: 'DeFi', day, ret_7d: null, ret_30d: 0, vol_30d_ann: null, beta: null,
    snapshot: null, freshness: 'MISSING', status: 'PARTIAL', factors: 4 }
  const props: PageProps = {
    symbol: 'A', watchlist: ['B'], toggleWatch() {}, onSymbol() {},
    data: {
      preview: true, release: day, bars, assets: [
        { ...asset, symbol: 'A', position: 2, score: 0 },
        { ...asset, symbol: 'B', position: 1, score: 0.875 },
      ],
      sectors: [{ day, sector: 'DeFi', asset_count: 2, avg_ret_7d: null, avg_ret_30d: 0, avg_taker_buy_7d: 0.5 }],
      matrix: [{ day, sector_a: 'DeFi', sector_b: 'DeFi', corr: null, pairs: 13 }],
      defi: [{ day: '2024-03-02', symbol: 'A', sector: 'DeFi', tvl: 0, tvl_status: 'ok', fees: null,
        fees_30d_status: 'partial', revenue: null, revenue_30d_status: 'not_configured' }],
      snapshot_days: [], baseline: [], quality: [], exceptions: [],
    },
  }
  const screener = renderToStaticMarkup(createElement(Screener, props))
  expect(screener).toContain('87.5')
  expect(screener.indexOf('Theo dõi B')).toBeLessThan(screener.indexOf('Theo dõi A'))
  expect(renderToStaticMarkup(createElement(Sectors, props))).toContain('13 ngày')
  const defi = renderToStaticMarkup(createElement(Defi, props))
  expect(defi).toContain('02/03/2024 UTC')
  expect(defi).toContain('Thiếu thành phần')
  expect(defi).toContain('Chưa cấu hình')
  expect(renderToStaticMarkup(createElement(Compare, props))).toContain('Thiếu giá đầu hoặc cuối kỳ')
})
