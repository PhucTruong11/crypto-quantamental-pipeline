import type { Bar, Snapshot, ChartPeriod, Candle } from './types'

export const csvColumns = {
  open:['open_usdt','Mở cửa'], high:['high_usdt','Cao nhất'],
  low:['low_usdt','Thấp nhất'], close:['close_usdt','Đóng cửa'],
  volume:['volume_usdt','Giá trị giao dịch'], change_1d:['return_1d','Lợi suất 1 ngày'],
  buy:['taker_buy_ratio','Tỷ lệ mua chủ động'], okx:['okx_close_usdt','Đóng cửa OKX'],
}
export type CSVField = keyof typeof csvColumns
export const defaultFields:CSVField[] = ['open','high','low','close','volume','change_1d']

export function watchlistCSV({bars,release}:Pick<Snapshot,'bars'|'release'>,symbols:string[],
  fields:CSVField[]=defaultFields,days=1){
  const rows=[['day_utc','symbol',...fields.map(k=>csvColumns[k][0])].join(',')]
  // Restrict text cells to dates and asset codes so spreadsheets never evaluate formulas.
  const dates=/^\d{4}-\d{2}-\d{2}$/.test(release)?calendar(release,days-1):['']
  for(const symbol of symbols){
    if(!/^[\p{L}\p{N}][\p{L}\p{N}._-]*$/u.test(symbol)) continue
    seriesFor(bars,symbol,dates).forEach((bar,i)=>{
      const values=fields.map(k=>Number.isFinite(bar?.[k])?bar?.[k]:'')
      rows.push([dates[i],symbol,...values].join(','))
    })
  }
  return rows.join('\r\n')
}

export function flowWindow(flow: NonNullable<Snapshot['flow']>, symbol: string, hours: number) {
  if (!flow.length) return []
  const latest = Math.max(...flow.map(r => Date.parse(r.bar_ts)))
  const index = new Map(flow.filter(r => r.symbol === symbol && !r.is_missing).map(r => [Date.parse(r.bar_ts), r]))
  return Array.from({ length: hours }, (_, i) => {
    const timestamp = latest - (hours - 1 - i) * 3_600_000
    return { time: new Date(timestamp).toISOString(), row: index.get(timestamp) }
  })
}

// Hourly windows follow the market clock, even if the selected symbol missed its last bar.
export function priceWindow(data:Pick<Snapshot,'release'|'bars'|'hourly_bars'|'flow'|'market_hour'>, symbol:string, period:ChartPeriod) {
  if(typeof period==='number') {
    const dates=calendar(data.release,period+29)
    const history=seriesFor(data.bars,symbol,dates)
    return {history, dates:dates.slice(-period-1), end:data.release, dailyChange:history.at(-1)?.change_1d}
  }
  const hours=period==='4H'?4:24
  const prices=data.hourly_bars ?? []
  const last=Math.max(data.market_hour?Date.parse(data.market_hour):-Infinity,...prices.map(b=>Date.parse(b.bar_ts)),...(data.flow??[]).map(b=>Date.parse(b.bar_ts)))
  const index=new Map(prices.filter(b=>b.symbol===symbol).map(b=>[Date.parse(b.bar_ts),b]))
  const stamp=(time:number)=>new Date(time).toISOString().slice(0,16).replace('T',' ')
  const times=Array.from({length:hours+29},(_,i)=>last-(hours+28-i)*3600000)
  return {history:times.map(time=>index.get(time)??null), dates:times.slice(-hours).map(stamp),
    end:stamp(last+3600000),dailyChange:null}
}

export function candleRange(rows:(Candle|null)[]) {
  const bars=rows.filter(b=>b!==null)
  if(!bars.length || bars.length!==rows.length) return null
  const open=bars[0].open
  return {open, high:Math.max(...bars.map(b=>b.high)), low:Math.min(...bars.map(b=>b.low)),
    volume:bars.every(b=>b.volume!=null)?bars.reduce((sum,b)=>sum+b.volume!,0):null,
    change:open>0?bars.at(-1)!.close/open-1:null}
}

// Return periods need one extra closing price. CSV and coverage count candles.
export function pricePeriods({bars,release,price_start}:Pick<Snapshot,'bars'|'release'|'price_start'>, base=[7,30,90], countCandles=false) {
  const start=price_start??bars.reduce((first,b)=>b.day<first?b.day:first,release)
  const span=(Date.parse(release)-Date.parse(start))/86400000 + Number(countCandles)
  return [...base,...[180,365].filter(n=>n<=span),...(span>365?[span]:[])]
}

export function calendar(end: string, days: number) {
  return Array.from({length: days + 1}, (_, i) =>
    new Date(Date.parse(end) - (days - i) * 86400000).toISOString().slice(0,10))
}

export function seriesFor(rows: Bar[], symbol: string, dates: string[]) {
  const bars = new Map(rows.filter(r => r.symbol === symbol).map(r => [r.day, r]))
  return dates.map(day => bars.get(day) ?? null)
}

function valid(n: number | null): n is number { return n != null && Number.isFinite(n) }
function mean(values: number[]) {
  return values.length ? values.reduce((a,b) => a+b,0) / values.length : null
}

// The calendar contains one entry per UTC day, including missing candles.
export function movingAverage(closes:(number|null)[], period:number) {
  return closes.map((_,i)=>{
    if(i+1<period) return null
    const window=closes.slice(i+1-period,i+1)
    return window.every((n):n is number=>valid(n)&&n>0) ? mean(window) : null
  })
}
export function summarize(bars: Bar[]) {
  const changes = bars.map(b => b.change_1d).filter(valid)
  const buys = bars.map(b => b.buy).filter(valid)
  const volumes = new Map<string, number>()
  for (const { symbol, volume } of bars) {
    if (valid(volume) && volume >= 0) volumes.set(symbol, volume)
  }
  return {
    up: changes.filter(v => v > 0).length, down: changes.filter(v => v < 0).length,
    flat: changes.filter(v => v === 0).length, count: changes.length, change: mean(changes),
    buy: mean(buys), buyCount: buys.length, volumes, volumeCount: volumes.size,
    volume: volumes.size ? [...volumes.values()].reduce((a,b) => a+b,0) : null,
  }
}

type Day = ReturnType<typeof summarize>
export function volumeDelta(last: Day, prev: Day) {
  if (last.volume == null || !prev.volume || last.volumeCount !== prev.volumeCount) return null
  for (const symbol of last.volumes.keys()) if (!prev.volumes.has(symbol)) return null
  return last.volume / prev.volume - 1
}
