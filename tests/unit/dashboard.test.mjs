import assert from "node:assert/strict"
import { test } from "node:test"
import { priceStats, correlate, checkBars } from "../../dashboard/market.js"

test("missing closes break both adjacent returns and peak-to-trough history",()=>{
  const a=priceStats([100,120,90,108])
  assert.equal(a.drawdown,-.25)
  assert.ok(Math.abs(a.volatility-Math.sqrt(.0675))<1e-12)
  const b=priceStats([100,120,null,108,54])
  assert.deepEqual(b.returns.slice(1),[null,null,-.5])
  assert.equal(b.n,2)
  assert.equal(b.drawdown,null)
})

test("Pearson uses aligned dates, never zeros for missing returns",()=>{
  assert.deepEqual(correlate([0,1,null,2,3],[0,-2,5,null,-6]),{n:3,r:-1})
  assert.deepEqual(correlate([0,1,2],[0,1,2]),{n:3,r:1})
  assert.equal(correlate([0,1,2],[0,null,2]).r,null)
  assert.equal(correlate([1,1,1],[0,1,2]).r,null)
})

test("separate absent days, invalid candles, absent OKX and spreads above 1%",()=>{
  const bar={open:95,high:100,low:94,close:100,volume:0,okx:101}
  const rows=[bar,undefined,{...bar,high:99},{...bar,volume:null},
              {...bar,okx:null},{...bar,okx:98.9}]
  assert.deepEqual(checkBars(rows),{missing:1,invalid:2,paired:4,unpaired:1,spreads:1})
})
