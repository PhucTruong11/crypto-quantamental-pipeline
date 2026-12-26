import { expect, test } from 'vitest'
import { analyzeCloses, driverWindow, pearson, riskProfile, simulate } from './quant'
import { calendar, pricePeriods } from './market'
import type { Bar } from './types'
import { comparePrices } from './Research'

test('long windows count closes for exports and intervals for returns, including legacy previews',()=>{
  const release='2026-12-25'
  const periods=(span:number,candles=false)=>pricePeriods({
    release,bars:calendar(release,span).map(day=>({day} as Bar)),
  },[7,30,90],candles)
  expect(periods(90)).toEqual([7,30,90])
  expect(periods(385)).toEqual([7,30,90,180,365,385])
  expect(periods(385,true).at(-1)).toBe(386)
})

test('empirical daily losses weight the tail boundary and require enough returns',()=>{
  const stats=analyzeCloses([100,90,85.5,...Array(28).fill(85.5)])
  const dates=calendar('2026-05-31',30)
  const risk=riskProfile(dates,stats,95)
  expect(risk.valueAtRisk).toBeCloseTo(.05)
  expect(risk.shortfall).toBeCloseTo((.10+.05*.5)/1.5)
  expect(risk.sharpe).toBeCloseTo(-.005*Math.sqrt(365)/stats.volatility!)
  expect(risk.sortino).toBeCloseTo(-.005*Math.sqrt(365)/Math.sqrt(.0125/30))
  expect(riskProfile(dates,stats,99).shortfall).toBeNull()
  expect(riskProfile(dates,analyzeCloses(Array(31).fill(1)),95)).toMatchObject({sharpe:null,sortino:null})
})

test('monthly compounding assigns returns to the closing date, marks partial months and refuses gaps',()=>{
  const dates=calendar('2024-03-02',32)
  const stats=analyzeCloses([100,110,121,...Array(28).fill(133.1),null,140])
  const {months}=riskProfile(dates,stats,95)
  expect(months[0]).toMatchObject({month:'2024-01',partial:true})
  expect(months[1]).toMatchObject({month:'2024-02',days:29,partial:false})
  expect(months[1].change).toBeCloseTo(.21)
  expect(months[2]).toMatchObject({partial:true,change:null,days:0})
})

test('sample risk, peak to trough, recovery and constant prices', () => {
  const a = analyzeCloses([100,125,100,110])
  expect(a.change).toBeCloseTo(.1)
  expect(a.drawdown).toBeCloseTo(-.2)
  expect(a.drawdowns.at(-1)).toBeCloseTo(-.12)
  expect(a.volatility).toBeCloseTo(Math.sqrt((.2**2+.25**2+.05**2)/2))
  expect(analyzeCloses([5,5,5])).toMatchObject({drawdown:0,volatility:0})
})
test('no bridging a missing UTC day or manufacturing a historical peak', () => {
  const a = analyzeCloses([10,11,null,13,12])
  expect(a.days).toBe(2)
  expect(a.returns.slice(1,3)).toEqual([null,null])
  expect(a.drawdown).toBeNull()
  expect(a.change).toBeCloseTo(.2)
  expect(analyzeCloses([0,1,1]).change).toBeNull()
})
test('Pearson uses only aligned pairs and no coefficient for a flat series', () => {
  expect(pearson([0,1,2,null,4],[8,6,4,100,0])).toEqual({count:4,r:-1})
  expect(pearson([1,1,1],[1,2,3]).r).toBeNull()
  expect(pearson([1,2,3],[1,null,3]).r).toBeNull()
})

test('daily drivers align UTC day t with t or t+1, never across a gap',()=>{
  const release='2026-12-25',symbol='ETH'
  const dates=calendar(release,7)
  const bars=[1,2,2,4,4,8,8,16].map((close,i)=>({symbol,day:dates[i],close} as Bar))
  const hourly_days=dates.slice(1).map((day,i)=>({symbol,day,hours:24,net:i%2?0:5,volume:10,trades:1}))
  const defi_history=dates.slice(1).map((day,i)=>({symbol,day,tvl:Math.floor(i/2),fees:0,revenue:null,
    fees_30d:0,revenue_30d:null,tvl_status:'ok',fees_status:'ok',revenue_status:'missing'}))
  const read=()=>driverWindow({release,bars,hourly_days,defi_history},symbol,7)
  const {rows,factors}=read()
  expect(rows[0]).toMatchObject({day:dates[1],imbalance:.5,fees:0,revenue:null})
  expect(factors[0]).toMatchObject({same:{count:7,r:1},next:{count:6,r:-1}})
  expect(factors[1].same).toEqual({count:6,r:1})
  expect(factors[2].same).toEqual({count:6,r:null})
  expect(factors[3].same).toEqual({count:0,r:null})
  hourly_days[0].hours=23
  hourly_days[1].volume=0
  defi_history.splice(2,1)
  const partial=read()
  expect(partial.rows[0].net).toBeNull()
  expect(partial.rows[1].imbalance).toBeNull()
  expect(partial.factors[0].same).toEqual({count:5,r:null})
  expect(partial.factors[1].same).toEqual({count:4,r:null})
})
test('portfolio holds original units, does not rebalance or redistribute gaps', () => {
  expect(simulate([[10,20,10],[5,5,10]],[75,25])).toEqual([1,1.75,1.25])
  expect(simulate([[10,null,10],[5,5,10]],[75,25])).toEqual([1,null,1.25])
  expect(simulate([[null,20],[5,5]],[75,25])).toBeNull()
  expect(simulate([[10,20],[5,5]],[80,25])).toBeNull()
  expect(simulate([[10,20],[5,5]],[-1,101])).toBeNull()
})

test('Pearson requires 80% of the original intervals, counting only aligned consecutive returns', () => {
  const left = analyzeCloses([10,10,20,20,10,null,30,30,60,60,30]).returns
  const right = analyzeCloses([32,32,16,16,20,20,20,20,10,10,12.5]).returns
  expect(pearson(left,right)).toEqual({count:8,r:-1})
  expect(pearson(left,[null,...right.slice(1)])).toEqual({count:7,r:null})
  expect(pearson(left.slice(0,7),right.slice(0,7))).toEqual({count:5,r:null})
})

test('comparison gaps break shared lines but preserve per-asset risk over the UTC year boundary', () => {
  const days = ['2025-12-30','2025-12-31','2026-01-01','2026-01-02','2026-01-03']
  const bars = [10,20,0,15,7.5].flatMap((value,i) => ['A','B'].map(symbol => {
    const close = symbol === 'A' ? value : 20
    return {symbol,day:days[i],open:close,high:close,low:close,close,volume:0,okx:null,buy:null,change_1d:null}
  }))
  const { series: [a,b], coverage } = comparePrices(bars,['A','B'],days[4],4)
  expect(coverage).toBe(4)
  expect(a).toMatchObject({returns:[1,null,null,-.5],days:2,change:-.25,drawdown:null})
  expect(a.volatility).toBeCloseTo(1.5 / Math.sqrt(2))
  expect(b).toMatchObject({values:[0,0,null,0,0],days:4,volatility:0,drawdown:0})
})

test('fractional percentage weights buy fixed units and missing components do not erase later values', () => {
  const series = [[80,160,40,80],[200,100,null,300],[8,10,16,4]]
  expect(simulate(series,[12.5,37.5,50])).toEqual([1,1.0625,null,.9375])
  expect(simulate(series,[.125,.375,.5])).toBeNull()
  expect(simulate([[80,160],[200]],[25,75])).toBeNull()
})
