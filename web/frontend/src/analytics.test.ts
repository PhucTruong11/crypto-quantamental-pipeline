import { expect, test } from 'vitest'
import { summarizeSector, relativeRisk, sessionProfile } from './quant'
import type { Snapshot } from './types'

test('sector breadth counts unchanged assets and removes a single leader',()=>{
  expect(summarizeSector([{symbol:'A',change:.25},{symbol:'B',change:0},{symbol:'C',change:-.1}]))
    .toMatchObject({up:1,median:0,withoutLeader:-.05,leader:'A'})
  expect(summarizeSector([{symbol:'A',change:0}]).withoutLeader).toBeNull()
  expect(summarizeSector([])).toMatchObject({mean:null,median:null})
})

test('fits daily asset returns on aligned benchmark returns and rejects sparse or constant series',()=>{
  const x = [-.1,.1,0,.2,.3]
  const y = [-.19,.21,.01,null,.61]
  const fit = relativeRisk(x,y)
  expect(fit.count).toBe(4)
  expect(fit.beta).toBeCloseTo(2)
  expect(fit.intercept).toBeCloseTo(.01)
  expect(fit.r2).toBeCloseTo(1)
  expect(relativeRisk(x,[null,...y.slice(1)]).beta).toBeNull()
  expect(relativeRisk([0,0,0,0,0],x).beta).toBeNull()
  expect(relativeRisk(x,[0,0,0,0,0]).r2).toBeNull()
})

test('hourly buckets follow UTC+7 at midnight, keep zero and exclude gaps and other assets',()=>{
  const rows = [0,5,null,10,20].map((net,i)=>({
    symbol:i===4?'ETH':'BTC', net, volume:50, sell:20, is_missing:i===3, trades:1, z:null,
    session_name:'US',bar_ts:new Date(Date.UTC(2026,0,i+1,17)).toISOString()
  })) satisfies Snapshot['flow']
  const data={flow:rows,release:'2026-01-05'}
  const result=sessionProfile(data,'BTC',7)
  expect(result.hours[0]).toMatchObject({count:2,avg:2.5})
  expect(result.dates).toHaveLength(8)
  expect(result.hours[17].avg).toBeNull()
  expect(result.cells.get('2026-01-02T00')).toEqual(0)
  expect(result.hours.reduce((n,h)=>n+h.count,0)).toBe(2)
  expect(sessionProfile(data,'BTC',0).hours[17].avg).toBe(2.5)
})

test('long sessions use only closed UTC days and regroup valid hours by local weekday',()=>{
  const hourly_days=['2026-01-04','2026-01-11','2026-01-12'].map((day,i)=>({
    symbol:'BTC',day,hours:24,net:0,volume:0,trades:0,
    net_by_hour:Array.from({length:24},(_,h)=>h===17?i*10:null),
  }))
  const profile=sessionProfile({hourly_days,release:'2026-01-11'},'BTC',7,30)
  expect(profile.hours[0]).toMatchObject({count:2,avg:5})
  expect(profile.week[0][0]).toEqual({count:2,sum:10})
  expect(profile.cells.get('2026-01-12T00')).toBe(10)
  expect(profile.cells.size).toBe(2)
})
