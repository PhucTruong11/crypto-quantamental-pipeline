import { createElement } from 'react'
import { renderToStaticMarkup } from 'react-dom/server'
import { expect, test } from 'vitest'
import { dailyCheck, flowTotals, Health, optionTerm, Radar, radarLeaders } from './Signals'
import { flowWindow } from './market'
import { dbtParents, lineage, sourceStats } from './Pipeline'
import { dependencies, ReleaseLineage } from './ReleaseLineage'
import { atlas } from './FlowMap'
import { readFileSync } from 'node:fs'
import type { PageProps } from './types'

const first = {
  symbol: 'BTC', session_name: 'Asia', is_missing: false, bar_ts: '2026-01-01T01:00:00Z',
  volume: 1000, sell: 400, net: 200, trades: 20, z: null,
}
const second = { ...first, bar_ts: '2026-01-01T02:00:00Z', volume: 100, sell: 0, net: 100 }

test('release trace keeps historical Hourly separate and never invents preview evidence',()=>{
  const raw=[...dependencies('screener_score').keys()]
  expect(raw).toContain('Binance 1H / Raw')
  expect(raw).toContain('DeFiLlama / Snapshot')
  expect(raw).not.toContain('DeFiLlama / Reconstructed history')
  expect(dependencies('option_chain').has('Deribit / Hourly snapshot')).toBe(true)
  const data={preview:false,lineage:{daily:{release_id:'today-r1',source_hourly_release_id:'prior-hour'},
    hourly:{release_id:'new-hour'}}}
  const html=renderToStaticMarkup(createElement(ReleaseLineage,{data}))
  expect(html).toContain('prior-hour')
  expect(html).not.toContain('new-hour')
  expect(renderToStaticMarkup(createElement(ReleaseLineage,{data:{...data,preview:true}}))).not.toContain('today-r1')
})

test('lineage matches direct dbt references in each mapped model',()=>{
  for(const [model,parents] of Object.entries(dbtParents)){
    const folder=model.startsWith('snap_')?'snapshots':model.startsWith('dim_')?'models/silver':model.startsWith('ops_')?'models/ops':'models/gold'
    const sql=readFileSync(new URL('../../../dbt/'+folder+'/'+model+'.sql',import.meta.url),'utf8')
    const refs=[...sql.matchAll(/\bref\(\s*['"]([^'"]+)['"]\s*\)/g)].map(match=>match[1])
    expect([...new Set(refs)].sort(),model).toEqual([...parents].sort())
  }
})

test('system map resolves every branch, with distinct preview and Serving inputs',()=>{
  for(const preview of [true,false]){
    const data={preview,bars:[],assets:[],defi:[],sectors:[],matrix:[],snapshot_days:[],baseline:[],
      quality:[],exceptions:[],release:'2026-12-23',options:[],ops:[]}
    const {columns,extra}=atlas(data)
    for(const [path,source] of sourceStats(data).entries()){
      const [origin,raw,bronze,silver]=columns.slice(0,4).map(column=>column.find(tile=>tile.path===path&&tile.row!==2)!)
      expect([origin.steps[0],raw.steps[0],bronze.steps[0],silver.steps[0]]).toEqual(['origin','raw',source.bronze,source.silver])
      expect([raw.from,bronze.from,silver.from]).toEqual([[origin.id],[raw.id],[bronze.id]])
    }
    const tiles=[...columns.flat(),...extra]
    const ids=new Set(tiles.map(tile=>tile.id))
    expect(ids.size).toBe(tiles.length)
    for(const tile of tiles){
      for(const input of tile.from) expect(ids.has(input),input).toBe(true)
      const {nodes,parents}=lineage(tile.path,data,false)
      for(const step of tile.steps) expect(nodes[step],tile.id).toBeDefined()
      for(const parent of Object.values(parents).flat()) expect(nodes[parent],parent).toBeDefined()
      expect(parents.options).toEqual(['deribit'])
      expect(parents.read).not.toContain('alerts')
      expect(parents.read).toContain('asset_baseline_7d')
      expect(parents.read).not.toContain('ops_quality_summary')
      expect(parents.read).not.toContain('feature_orderflow_1h')
    }
  }
})

test('flow diagram counts observed output only, preserving absent and empty feeds',()=>{
  const bar={symbol:'BTC',day:'2026-01-01',open:2,high:3,low:1,close:2,okx:2,buy:null,volume:0,change_1d:null}
  const data={bars:[bar,{...bar,symbol:'ETH',okx:null}],defi:[]}
  expect(sourceStats(data).map(s=>s.count)).toEqual([2,1,undefined,0])
  const hourly=sourceStats({...data,flow:[{...second,is_missing:true},{...first,net:null}]})[2]
  expect(hourly).toMatchObject({count:1,symbols:1,first:first.bar_ts,latest:first.bar_ts})
})

test('flow weights the buy share by volume and keeps real zeroes', () => {
  expect(flowTotals([first, second])).toMatchObject({ buy: 700, sell: 400, net: 300, share: 700 / 1100 })
  expect(flowTotals([{ ...first, volume: 0, sell: 0, net: 0 }])).toMatchObject({ buy: 0, net: 0, share: null })
})

test('missing slots stay aligned with the latest hour across all symbols', () => {
  for (const last of [{ ...second, symbol: 'ETH' }, { ...second, is_missing: true }]) {
    const rows = flowWindow([last, first], 'BTC', 2)
    expect(rows.map(slot => slot.row?.net)).toEqual([200, undefined])
    expect(flowTotals(rows.map(slot => slot.row))).toMatchObject({ buy: null, net: null, share: null })
  }
})

test('an existing candle with unavailable taker data still counts towards hourly coverage', () => {
  const flow = Array.from({ length: 168 }, (_, i) => ({
    ...first, bar_ts: new Date(Date.UTC(2026, 0, 1, i)).toISOString(),
    net: i === 0 ? null : first.net, sell: i === 0 ? null : first.sell,
  }))
  const day = '2026-01-07'
  const props: PageProps = {
    symbol: 'BTC', watchlist: [], toggleWatch() {}, onSymbol() {},
    data: {
      preview: true, release: day, flow, bars: [], exceptions: [], snapshot_days: [],
      assets: [{ symbol: 'BTC', day, sector: 'L1', ret_7d: null, ret_30d: null, vol_30d_ann: null,
        beta: null, snapshot: null, freshness: 'MISSING', status: 'NOT_RANKABLE', score: null, factors: 0, position: null }],
      quality: [{ first_day: day, last_day: day, candles: 1, compared: 0, anomalies: 0 }],
      baseline: [], sectors: [], matrix: [], defi: [],
    },
  }
  expect(flowTotals(flow).net).toBeNull()
  expect(renderToStaticMarkup(createElement(Health, props))).not.toContain('Thiếu nến giờ')
  flow[0].is_missing = true
  expect(renderToStaticMarkup(createElement(Health, props))).toContain('Thiếu nến giờ')
  flow[167].is_missing = true
  expect(renderToStaticMarkup(createElement(Health, props))).toContain('07/01/2026 22:00')
})

const call = {
  currency: 'BTC', expiry: '2026-01-31', strike: 95, side: 'C', underlying: 102,
  as_of: '2026-01-01T00:00:00Z', oi: 4, iv: 45,
} as const
const put = { ...call, side: 'P', oi: 2, iv: 55 } as const

test('Max Pain uses USD intrinsic payout, lower strike on ties and complete OI',()=>{
  const highCall = {...call,strike:110}
  const highPut = {...put,strike:110,oi:5}
  // At 95 the payout is 75 USD. At 110 it is 60 USD.
  expect(optionTerm([highPut,call,put,highCall]).pain).toBe(110)
  expect(optionTerm([{...highPut,oi:4},call,put,highCall]).pain).toBe(95)
  expect(optionTerm([call,put,highCall]).pain).toBeNull()
  expect(optionTerm([call,{...put,oi:null}]).pain).toBeNull()
  expect(optionTerm([{...call,oi:0},{...put,oi:0}]).pain).toBeNull()
})

test('ATM uses both mark IVs at the closest strike, preserving percentage units', () => {
  expect(optionTerm([call, put])).toMatchObject({ atm: 95, iv: 50, ratio: 0.5 })
  const closer = { ...call, strike: 105, oi: null }
  expect(optionTerm([call, put, closer])).toMatchObject({ atm: 105, iv: null, ratio: null })
  expect(optionTerm([{ ...call, oi: 0 }, put]).ratio).toBeNull()
})

test('OI sums listed contracts by side, while missing OI and unpaired ATM IV remain unknown', () => {
  const higherCall = { ...call, strike: 105, oi: 6 }
  expect(optionTerm([call, put, higherCall])).toMatchObject({ call: 10, put: 2, ratio: 0.2, iv: null })
  expect(optionTerm([call, { ...put, oi: null }, higherCall]).ratio).toBeNull()
  expect(optionTerm([call, { ...put, oi: 0 }]).ratio).toBe(0)
  expect(optionTerm([call]).put).toBeNull()
})

test('a missing date, invalid OHLCV and absent OKX close are different issues', () => {
  const bar = {
    symbol: 'BTC', day: '2026-01-01', open: 95, low: 90, high: 110, close: 100, volume: 0,
    buy: null, change_1d: null, okx: 101,
  }
  expect(dailyCheck([bar, null, { ...bar, day: '2026-01-03', high: 98, okx: null },
    { ...bar, day: '2026-01-04', volume: null, okx: 101.1 }]))
    .toEqual({ missing: 1, invalid: 2, unpaired: 1, spreads: 1 })
})

test('Radar uses the hourly baseline without an alert feed', () => {
  const baseline = [{symbol:'BTC',last_hour:first.bar_ts,bars:120,status:'READY',buy:0}]
  const html = renderToStaticMarkup(createElement(Radar, {data:{baseline},symbol:'BTC',onSymbol:()=>{}}))
  expect(html).toContain('120 / 168')
  expect(html).toContain('Đường cơ sở 7 ngày')
  expect(html).not.toContain('5 phút')
})

test('Radar compares aligned hours in percentage points, preserving zero buys and excluding missing metrics',()=>{
  const symbols=['BTC','ETH','A','B','C','D','E','F']
  const base=symbols.map(symbol=>({symbol,last_hour:second.bar_ts,bars:168,status:'READY',buy:.5}))
  const flow=symbols.map(symbol=>({...second,symbol,sell:25}))
  flow[1].sell=100
  flow[2].volume=0
  flow[3].is_missing=true
  base[4].status='WARMUP'
  base[5].last_hour=first.bar_ts
  flow[6].bar_ts=first.bar_ts
  expect(radarLeaders(base,[...flow.slice(0,7),{...flow[7],sell:null}]))
    .toEqual([{symbol:'ETH',delta:-50},{symbol:'BTC',delta:25}])
  expect(radarLeaders(base,[])).toEqual([])
})
