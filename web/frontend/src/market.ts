import type { Bar, Snapshot } from './types'

export function flowWindow(flow: NonNullable<Snapshot['flow']>, symbol: string, hours: number) {
  if (!flow.length) return []
  const latest = Math.max(...flow.map(r => Date.parse(r.bar_ts)))
  const index = new Map(flow.filter(r => r.symbol === symbol && !r.is_missing).map(r => [Date.parse(r.bar_ts), r]))
  return Array.from({ length: hours }, (_, i) => {
    const timestamp = latest - (hours - 1 - i) * 3_600_000
    return { time: new Date(timestamp).toISOString(), row: index.get(timestamp) }
  })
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
