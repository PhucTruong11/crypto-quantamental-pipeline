type Value = number | null | undefined

export function num(n: Value, decimals = 2) {
  return n == null || !Number.isFinite(n) ? '—' : n.toLocaleString('en-US', {
    minimumFractionDigits: decimals, maximumFractionDigits: decimals,
  })
}

export function price(n: Value) {
  if (n == null || !Number.isFinite(n)) return '—'
  return num(n, n >= 1 || n === 0 ? 2 : Math.min(12, Math.max(4, 3 - Math.floor(Math.log10(Math.abs(n))))))
}

export function pct(n: Value) {
  return n == null || !Number.isFinite(n) ? '—' : (n > 0 ? '+' : '') + num(n * 100) + '%'
}

export function compact(n: Value) {
  return n == null || !Number.isFinite(n) ? '—' : n.toLocaleString('en-US', {
    notation: 'compact', maximumFractionDigits: 2,
  })
}

export function tone(n: Value) {
  return n == null ? '' : n > 0 ? 'up' : n < 0 ? 'down' : ''
}
export const shortDate = (day: string) => day.slice(0,10).split('-').reverse().slice(0,2).join('/')
