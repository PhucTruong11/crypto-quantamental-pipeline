import { calendar, seriesFor, flowWindow } from './market'
import type { Bar, Snapshot } from './types'

type Price = number | null

function positive(value: Price) {
  return value != null && Number.isFinite(value) && value > 0 ? value : null
}

export function prices(bars: Bar[], symbol: string, dates: string[]) {
  return seriesFor(bars, symbol, dates).map(row => positive(row?.close ?? null))
}

// Return at index i spans closes i and i+1. A gap invalidates both adjacent returns.
export function analyzeCloses(closes: Price[]) {
  const values = closes.map(positive)
  const first = values[0] ?? null, last = values.at(-1) ?? null
  const returns = values.slice(1).map((v,i) => {
    const prev = values[i]
    return v && prev ? v / prev - 1 : null
  })
  const valid = returns.filter(r => r != null)
  const days = valid.length
  const mean = days ? valid.reduce((a,b)=>a+b,0) / days : 0
  const volatility = days > 1 ? Math.sqrt(valid.reduce((a,r)=>a+(r-mean)**2,0)/(days-1)) : null
  const complete = days > 0 && days === values.length - 1
  let peak = 0
  const drawdowns = values.map(v => {
    if (!complete || !v) return null
    peak = Math.max(v,peak)
    return v/peak-1
  })
  return {
    first,last,returns,days,complete,volatility,drawdowns,
    change:first && last ? last/first-1 : null,
    drawdown:complete ? Math.min(...drawdowns.filter(d=>d!=null)) : null,
  }
}

export function pearson(left: Price[], right: Price[]) {
  const {count,r}=relativeRisk(left,right)
  return {count,r}
}

export function riskProfile(dates:string[],stats:ReturnType<typeof analyzeCloses>,confidence:95|99) {
  const rows=stats.returns.map((r,i)=>({day:dates[i+1],r}))
  const months=Array.from(Map.groupBy(rows,row=>row.day.slice(0,7)),([month,points])=>{
    const last=points.at(-1)!.day
    const partial=!points[0].day.endsWith('-01') || new Date(Date.parse(last)+86400000).getUTCDate()!==1
    const valid=points.filter(p=>p.r!=null)
    const change=valid.length===points.length?valid.reduce((v,p)=>v*(1+p.r!),1)-1:null
    return {month,partial,change,points,days:valid.length}
  })
  const ranked=rows.flatMap(({day,r})=>r==null?[]:[{day,r}]).sort((a,b)=>a.r-b.r)
  const n=ranked.length
  const enough=n>=Math.max(2,Math.ceil(rows.length*.8))
  const mean=n?ranked.reduce((s,p)=>s+p.r,0)/n:0
  const downside=n?Math.sqrt(ranked.reduce((s,p)=>s+Math.min(0,p.r)**2,0)/n):0
  const ratio=(sd:Price)=>enough&&sd!=null&&sd>1e-12?Math.sqrt(365)*mean/sd:null
  // Empirical losses. Only the fraction of the boundary observation inside the tail contributes to ES.
  const mass=n*(100-confidence)/100
  const tail=enough&&mass>=1?ranked.slice(0,Math.ceil(mass)):[]
  const valueAtRisk=tail.length?-tail.at(-1)!.r:null
  const shortfall=tail.length?-tail.reduce((s,p,i)=>s+p.r*Math.min(1,mass-i),0)/mass:null
  return {months,ranked,sharpe:ratio(stats.volatility),sortino:ratio(downside),tail,valueAtRisk,shortfall}
}

export function driverWindow(data:Pick<Snapshot,'bars'|'release'|'hourly_days'|'defi_history'>, symbol:string, days:number) {
  const dates=calendar(data.release,days)
  const closes=prices(data.bars,symbol,dates)
  const {returns,change}=analyzeCloses(closes)
  const hourly=new Map(data.hourly_days?.filter(r=>r.symbol===symbol).map(r=>[r.day,r]))
  const history=new Map(data.defi_history?.filter(r=>r.symbol===symbol).map(r=>[r.day,r]))
  const rows=dates.slice(1).map((day,i)=>{
    const flow=hourly.get(day), defi=history.get(day)
    const net=flow?.hours===24 ? flow.net : null
    const imbalance=net!=null && flow?.volume!=null && flow.volume>0 ? net/flow.volume : null
    return {day,close:closes[i+1],ret:returns[i],hours:flow?.hours??0,net,imbalance,
      tvl:defi?.tvl??null,fees:defi?.fees??null,revenue:defi?.revenue??null,defi}
  })
  const factors=(['net','tvl','fees','revenue'] as const).map(key=>{
    // Signed USD changes allow a zero or negative observation. Never bridge a gap.
    const x=key==='net' ? rows.map(r=>r.imbalance) : rows.slice(1).map((r,i)=>{
      const a=rows[i][key], b=r[key]
      return a==null || b==null ? null : b-a
    })
    const y=returns.slice(days-x.length)
    return {key,same:pearson(x,y),next:pearson(x.slice(0,-1),y.slice(1))}
  })
  return {rows,change,factors}
}

// x = benchmark, y = asset. Both must refer to the same UTC return interval.
export function relativeRisk(left: Price[], right: Price[]) {
  const pairs = left.flatMap((x,i) => {
    const y = right[i]
    return x!=null && y!=null && Number.isFinite(x) && Number.isFinite(y) ? [[x,y]] : []
  })
  const count = pairs.length
  // Require 80% coverage per pair. A constant return series has no correlation.
  if (count < Math.max(3,Math.ceil(Math.max(left.length,right.length)*.8)))
    return {count,r:null,beta:null,intercept:null,r2:null}
  const mx = pairs.reduce((sum,[x])=>sum+x,0)/count
  const my = pairs.reduce((sum,[,y])=>sum+y,0)/count
  let xx=0, yy=0, xy=0
  for (const [x,y] of pairs) {
    xx+=(x-mx)**2
    yy+=(y-my)**2
    xy+=(x-mx)*(y-my)
  }
  const r = xx > 1e-24 && yy > 1e-24 ? Math.max(-1,Math.min(1,xy/Math.sqrt(xx*yy))) : null
  const beta = xx>1e-24 ? xy/xx : null
  return {count,r,beta,intercept:beta==null?null:my-beta*mx,r2:r==null?null:r*r}
}

export function summarizeSector(rows:{symbol:string;change:number}[]) {
  const ranked=[...rows].sort((a,b)=>b.change-a.change || a.symbol.localeCompare(b.symbol))
  const n=ranked.length
  const sum=ranked.reduce((v,a)=>v+a.change,0)
  return {
    count:n,up:ranked.filter(a=>a.change>0).length,mean:n?sum/n:null,
    median:n?(ranked[Math.floor(n/2)].change+ranked[Math.floor((n-1)/2)].change)/2:null,
    leader:ranked[0]?.symbol??null,withoutLeader:n>1?(sum-ranked[0].change)/(n-1):null,
  }
}

export function sessionProfile(data:Pick<Snapshot,'flow'|'hourly_days'|'release'>,symbol:string,offset:0|7,days=7) {
  const history=new Map(data.hourly_days?.filter(r=>r.symbol===symbol).map(r=>[r.day,r.net_by_hour]))
  const slots=days===7
    ? flowWindow(data.flow??[],symbol,168).map(({time,row})=>({time,net:row?.net}))
    : calendar(data.release,days-1).flatMap(day=>Array.from({length:24},(_,h)=>({
        time:day+'T'+String(h).padStart(2,'0')+':00:00Z',net:history.get(day)?.[h],
      })))
  const cells=new Map<string,number>()
  const dates=new Set<string>()
  const buckets=Array.from({length:24},()=>[] as number[])
  const week=Array.from({length:24},()=>Array.from({length:7},()=>({sum:0,count:0})))
  for(const {time,net} of slots){
    const local=new Date(Date.parse(time)+offset*3_600_000)
    const key=local.toISOString().slice(0,13)
    dates.add(key.slice(0,10))
    if(net==null || !Number.isFinite(net)) continue
    buckets[local.getUTCHours()].push(net)
    cells.set(key,net)
    const bin=week[local.getUTCHours()][(local.getUTCDay()+6)%7]
    bin.sum+=net
    bin.count++
  }
  const hours=buckets.map((values,hour)=>({
    hour,count:values.length,avg:values.length?values.reduce((a,b)=>a+b,0)/values.length:null,
  }))
  return {cells,dates:[...dates],hours,week,start:slots[0]?.time,end:slots.at(-1)?.time}
}

// Initial capital = 1. Units stay fixed even when a component's price is missing.
export function simulate(series: Price[][], weights:number[]) {
  if (!series.length || weights.length!==series.length ||
    weights.some(w=>!Number.isFinite(w) || w<=0) ||
    Math.abs(weights.reduce((a,b)=>a+b,0)-100)>1e-8 ||
    series.some(row=>row.length!==series[0].length || !positive(row[0]))) return null
  return series[0].map((_,i)=>{
    let value = 0
    for (const [k,row] of series.entries()) {
      const price = positive(row[i])
      if (!price) return null
      value += weights[k]/100 * (price/row[0]!)
    }
    return value
  })
}
