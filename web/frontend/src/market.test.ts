import { expect, test } from 'vitest'
import { calendar, seriesFor, summarize, volumeDelta, movingAverage, watchlistCSV, priceWindow, candleRange } from './market'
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

const hourly_bars = Array.from({length:53},(_,i)=>({
  symbol:'BTC', bar_ts:new Date(Date.UTC(2026,0,2,1+i-52)).toISOString(),
  open:100+i,close:101+i,low:98+i,high:102+i,volume:i===52?0:10,
}))
const snapshot = {hourly_bars,release:start.day,bars:[start]}

test('4H and 1D use closed UTC hourly slots across midnight and keep SMA warmup separate',()=>{
  const short=priceWindow(snapshot,'BTC','4H')
  expect(short.dates).toEqual(['2026-01-01 22:00','2026-01-01 23:00','2026-01-02 00:00','2026-01-02 01:00'])
  expect(short.end).toBe('2026-01-02 02:00')
  expect(candleRange(short.history.slice(-4))).toEqual({open:149,low:147,high:154,volume:30,change:153/149-1})
  const day=priceWindow(snapshot,'BTC','1D')
  expect(day.dates).toHaveLength(24)
  expect(movingAverage(day.history.map(b=>b?.close??null),30).at(-24)).toBe(115.5)
  expect(priceWindow(snapshot,'BTC',7).dates.at(-1)).toBe(start.day)
})

test('a missing hour leaves a chart gap and withholds window statistics',()=>{
  const missing=hourly_bars.map((b,i)=>i===52?{...b,symbol:'ETH'}:b)
  const rows=priceWindow({...snapshot,hourly_bars:missing},'BTC','4H').history.slice(-4)
  expect(rows.at(-1)).toBeNull()
  expect(candleRange(rows)).toBeNull()
  expect(candleRange([null,...hourly_bars.slice(-3)])).toBeNull()
})
