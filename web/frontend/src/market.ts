import type { Bar, Snapshot } from './types'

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

// Return periods need one extra closing price. CSV and coverage count candles.
export function pricePeriods({bars,release}:Pick<Snapshot,'bars'|'release'>, base=[7,30,90], countCandles=false) {
  const start=bars.reduce((first,b)=>b.day<first?b.day:first,release)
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
