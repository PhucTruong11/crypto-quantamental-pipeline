import { expect, test } from 'vitest'
import { calendar, seriesFor, summarize, volumeDelta } from './market'
import { price, pct } from './format'
import type { Bar } from './types'

const start = {symbol:'BTC',day:'2026-12-31',close:100,volume:0,buy:null,change_1d:0} as Bar
test('UTC dates cross year and missing prices leave a gap', () => {
  const dates = calendar('2027-01-02', 2)
  expect(dates).toEqual(['2026-12-31','2027-01-01','2027-01-02'])
  const rows = [start, {...start, symbol:'ETH', day:dates[1]}]
  expect(seriesFor(rows,'BTC',dates)).toEqual([start,null,null])
})
test('flat is not down, missing metrics do not become zero', () => {
  const day = summarize([start,{...start, symbol:'ETH',volume:30,buy:0.2,change_1d:-0.1}])
  expect(day).toMatchObject({up:0, down:1, flat:1, volume:30, buy:0.2, change:-0.05})
  expect(summarize([start]).buy).toBeNull()
  expect(summarize([]).volume).toBeNull()
  expect(price(0.00000421)).toContain('421')
  expect(pct(null)).toBe('—')
})
test('day-over-day volume compares the same assets and keeps valid zeroes', () => {
  const eth = { ...start, symbol: 'ETH', volume: 80 }
  const prev = summarize([start, eth])
  expect(volumeDelta(summarize([{ ...eth, volume: 100 }, start]), prev)).toBe(0.25)
  expect(volumeDelta(summarize([start, { ...eth, symbol: 'SOL' }]), prev)).toBeNull()
  expect(volumeDelta(summarize([start, { ...eth, volume: null }]), prev)).toBeNull()
  expect(volumeDelta(summarize([start, { ...eth, volume: 0 }]), prev)).toBe(-1)
  expect(volumeDelta(summarize([start]), summarize([start]))).toBeNull()
  expect(summarize([{ ...start, volume: -1 }]).volume).toBeNull()
})
