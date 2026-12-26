import { expect, test } from 'vitest'
import { calendar, seriesFor, summarize, volumeDelta, movingAverage, watchlistCSV } from './market'
import { price, pct } from './format'
import type { Bar } from './types'

const start = {symbol:'BTC',day:'2026-12-31',close:100,volume:0,buy:null,change_1d:0} as Bar
test('watchlist export keeps zeroes, leaves missing release bars blank and excludes formula cells',()=>{
  const bars=[{...start,open:98,high:101,low:96},{...start,symbol:'ETH',day:'2026-12-30'}]
  expect(watchlistCSV({bars,release:start.day},['BTC','ETH','=1+1']).split('\r\n').slice(1)).toEqual([
    '2026-12-31,BTC,98,101,96,100,0,0',
    '2026-12-31,ETH,,,,,,',
  ])
})
test('CSV includes only selected metrics and exactly the requested UTC dates per asset',()=>{
  const bars=[{...start,buy:0,okx:99}, {...start,day:'2026-12-29',buy:1},
    {...start,day:'2027-01-02',close:101,okx:Infinity,buy:.51}]
  expect(watchlistCSV({bars,release:'2027-01-02'},['BTC'],['buy','okx'],3)).toBe([
    'day_utc,symbol,taker_buy_ratio,okx_close_usdt',
    '2026-12-31,BTC,0,99',
    '2027-01-01,BTC,,',
    '2027-01-02,BTC,0.51,',
  ].join('\r\n'))
})
test('SMA resets on gaps or invalid closes and only uses trailing days',()=>{
  expect(movingAverage([1,2,3,4,null,2,4,6,0,5,6,7],3))
    .toEqual([null,null,2,3,null,null,null,4,null,null,null,6])
  expect(movingAverage([1,2],7)).toEqual([null,null])
})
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
