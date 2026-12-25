import { Board } from './Board'
import { t } from './i18n'
import { useMemo, useState } from 'react'
import { createColumnHelper, flexRender, getCoreRowModel, getSortedRowModel, useReactTable } from '@tanstack/react-table'
import { ArrowDown, ArrowUp, ArrowUpDown, LayoutGrid, List, RotateCcw, Search, Star, X } from 'lucide-react'
import type { Asset, Bar, PageProps } from './types'
import { Chart } from './Chart'
import { Coin, names } from './Coin'
import { compact, num, pct, price, shortDate, tone } from './format'
import { calendar } from './market'
import { prices, analyzeCloses } from './quant'
import './research.css'

type Amount = number | null
const dateLabel = (day: string | null) => day ? day.split('-').reverse().join('/') : '—'
const delta = (value: Amount) => <span className={tone(value)}>{pct(value)}</span>
const rankLabels: Record<string, string> = {
  RANKED: 'Đủ yếu tố', PARTIAL: 'Một phần', NOT_RANKABLE: 'Chưa xếp hạng',
}

function SectorFilter({ items, value, onChange }: {
  items: { sector: string }[], value: string, onChange: (value: string) => void
}) {
  return <select aria-label={t('Lọc theo ngành')} value={value} onChange={e => onChange(e.target.value)}>
    <option value="">{t('Tất cả ngành')}</option>
    {value && !items.some(item => item.sector === value) && <option disabled>{value}</option>}
    {[...new Set(items.map(item => item.sector))].sort().map(name => <option key={name}>{name}</option>)}
  </select>
}

function AssetLink({ symbol, onSymbol }: Pick<PageProps, 'symbol' | 'onSymbol'>) {
  return <button className="rs-asset" onClick={() => onSymbol(symbol)}>
    <Coin symbol={symbol} size={25} />{symbol}
  </button>
}

const column = createColumnHelper<Asset>()
const columns = [
  column.accessor('symbol', { header: 'Tài sản' }),
  column.accessor('sector', { header: 'Ngành' }),
  column.accessor(a => a.position ?? undefined, { id: 'position', header: 'Hạng', sortDescFirst: false }),
  column.accessor(a => a.score ?? undefined, { id: 'score', header: 'Điểm / 100', cell: ({ row }) => {
    const score = row.original.score
    return score == null ? '—' : <span className="rs-score">
      <span className="rs-track"><i style={{ width: score * 100 + '%' }} /></span>{num(score * 100, 1)}
    </span>
  }}),
  column.accessor('factors', { header: 'Yếu tố', cell: ({ getValue }) => num(getValue(), 0) + '/6' }),
  column.accessor(a => a.ret_7d ?? undefined, { id: 'ret_7d', header: '7 ngày', cell: ({ row }) => delta(row.original.ret_7d) }),
  column.accessor(a => a.ret_30d ?? undefined, { id: 'ret_30d', header: '30 ngày', cell: ({ row }) => delta(row.original.ret_30d) }),
  column.accessor('status', { header: 'Trạng thái', cell: ({ getValue }) =>
    <span className="rs-status" data-state={getValue()} title={getValue()}>{t(rankLabels[getValue()] ?? getValue())}</span> }),
  column.accessor(a => a.snapshot ?? undefined, { id: 'snapshot', header: 'Ngày DeFi', cell: ({ row }) =>
    <span title={row.original.freshness}>{dateLabel(row.original.snapshot)}</span> }),
]

export function Screener({ data, onSymbol, watchlist, toggleWatch }: PageProps) {
  const [search, setSearch] = useState('')
  const [sector, setSector] = useState('')
  const [status, setStatus] = useState('')
  const [cards, setCards] = useState(() => typeof window !== 'undefined' && window.matchMedia('(max-width: 760px)').matches)
  const filtered = useMemo(() => data.assets.filter(a =>
    (!sector || a.sector === sector) && (!status || a.status === status) &&
    (a.symbol + ' ' + (names[a.symbol] ?? '')).toUpperCase().includes(search.trim().toUpperCase())
  ), [data.assets, sector, status, search])
  const table = useReactTable({
    columns, data: filtered, getRowId: a => a.symbol,
    getCoreRowModel: getCoreRowModel(), getSortedRowModel: getSortedRowModel(),
    initialState: { sorting: [{ id: 'sector', desc: false }, { id: 'position', desc: false }] },
    defaultColumn: { sortUndefined: 'last', sortingFn: 'basic' }, renderFallbackValue: '—',
  })
  const rows = table.getRowModel().rows

  function reset() {
    setSearch('')
    setSector('')
    setStatus('')
    table.resetSorting()
  }

  function asset(symbol: string) {
    const watched = watchlist.includes(symbol)
    return <span className="rs-identity">
      <button className="rs-star" aria-label={t('Theo dõi')+' ' + symbol} aria-pressed={watched}
        onClick={() => toggleWatch(symbol)}><Star size={16} fill={watched ? 'currentColor' : 'none'} /></button>
      <AssetLink symbol={symbol} onSymbol={onSymbol} />
    </span>
  }

  return <section className="panel research">
    <div className="rs-controls">
      <label className="rs-search"><Search size={16} />
        <input type="search" aria-label={t('Tìm mã')} placeholder={t('Tìm mã hoặc tên…')} value={search} onChange={e => setSearch(e.target.value)} />
      </label>
      <SectorFilter items={data.assets} value={sector} onChange={setSector} />
      <select aria-label={t('Trạng thái xếp hạng')} value={status} onChange={e => setStatus(e.target.value)}>
        <option value="">{t('Mọi trạng thái')}</option>
        {Object.entries(rankLabels).map(([key, name]) => <option key={key} value={key}>{t(name)}</option>)}
      </select>
      <button className="btn" onClick={reset}><RotateCcw size={14} />{t('Đặt lại')}</button>
      <div className="tabs">
        <button aria-label={t('Danh sách')} aria-pressed={!cards} className={!cards ? 'active' : ''} onClick={() => setCards(false)}><List size={17} /></button>
        <button aria-label={t('Dạng thẻ')} aria-pressed={cards} className={cards ? 'active' : ''} onClick={() => setCards(true)}><LayoutGrid size={17} /></button>
      </div>
    </div>
    <p className="rs-note" role="status">{rows.length ? `${rows.length} / ${data.assets.length} ${t('mã · Hạng tính trong từng ngành. Điểm một phần chỉ dùng các yếu tố có dữ liệu.')}` : t('Không tìm thấy mã phù hợp. Thử đổi bộ lọc hoặc đặt lại.')}</p>
    {rows.length > 0 && (cards ? <div className="rs-cards">
      {rows.map(row => <article key={row.id}>
        {asset(row.id)}
        <dl>{row.getVisibleCells().slice(1).map(cell => <div key={cell.id}>
          <dt>{t(cell.column.columnDef.header as string)}</dt>
          <dd>{flexRender(cell.column.columnDef.cell, cell.getContext())}</dd>
        </div>)}</dl>
      </article>)}
    </div> : <div className="table-wrap"><table aria-label={t('Xếp hạng theo ngành')}>
      <thead><tr>{table.getFlatHeaders().map(h => {
        const order = h.column.getIsSorted()
        const Icon = order === 'asc' ? ArrowUp : order === 'desc' ? ArrowDown : ArrowUpDown
        return <th key={h.id} scope="col" aria-sort={h.column.getSortIndex() !== 0 ? undefined : order === 'asc' ? 'ascending' : 'descending'}>
          <button className="rs-sort" onClick={h.column.getToggleSortingHandler()}>
            {t(h.column.columnDef.header as string)}<Icon size={13} />
          </button>
        </th>
      })}</tr></thead>
      <tbody>{rows.map(row => <tr key={row.id}>
        <td>{asset(row.id)}</td>
        {row.getVisibleCells().slice(1).map(cell => <td key={cell.id}>{flexRender(cell.column.columnDef.cell, cell.getContext())}</td>)}
      </tr>)}</tbody>
    </table></div>)}
  </section>
}

function ReturnBar({ value, scale }: { value: Amount, scale: number }) {
  if (value == null) return <>—</>
  return <span className={'rs-return ' + tone(value)}>
    <span className="rs-axis"><i style={{
      width: Math.abs(value) / scale * 50 + '%', [value < 0 ? 'right' : 'left']: '50%',
    }} /></span>
    {pct(value)}
  </span>
}

export function Sectors({ data }: PageProps) {
  const { sectors, matrix } = data
  if (!sectors.length) return <section className="panel muted">{t('Chưa có dữ liệu ngành.')}</section>
  const names = sectors.map(s => s.sector)
  const scale = Math.max(0.01, ...sectors.flatMap(s => [Math.abs(s.avg_ret_7d ?? 0), Math.abs(s.avg_ret_30d ?? 0)]))
  return <Board id="sectors" className="research rs-stack">
    <section className="panel">
      <div className="panel-head"><h2>{t('Hiệu suất theo ngành')}</h2><span className="muted">{dateLabel(data.release)} UTC</span></div>
      <div className="table-wrap"><table aria-label={t('Hiệu suất theo ngành')}>
        <thead><tr><th>{t('Ngành')}</th><th>{t('Số mã')}</th><th>{t('7 ngày')}</th><th>{t('30 ngày')}</th><th>{t('Mua chủ động · 7N')}</th></tr></thead>
        <tbody>{sectors.map(s => <tr key={s.sector}>
          <td><strong>{s.sector}</strong></td><td>{s.asset_count}</td>
          <td><ReturnBar value={s.avg_ret_7d} scale={scale} /></td>
          <td><ReturnBar value={s.avg_ret_30d} scale={scale} /></td>
          <td>{pct(s.avg_taker_buy_7d).replace(/^\+/, '')}</td>
        </tr>)}</tbody>
      </table></div>
      <p className="rs-note">{t('Lợi suất trung bình 7 và 30 ngày dùng chung thang đo. Vạch giữa đánh dấu 0%.')}</p>
    </section>
    <section className="panel">
      <div className="panel-head">
        <h2>{t('Tương quan lợi suất · 30 ngày')}</h2>
        <div className="rs-legend">−1<i />+1</div>
      </div>
      {!matrix.length ? <p className="rs-note">{t('Chưa có hệ số tương quan.')}</p> :
        <div className="table-wrap"><table className="rs-matrix" aria-label={t('Tương quan giữa các ngành')}>
          <thead><tr><th scope="col">{t('Ngành')}</th>{names.map(n => <th key={n} scope="col">{n}</th>)}</tr></thead>
          <tbody>{names.map(a => <tr key={a}><th scope="row">{a}</th>
            {names.map(b => {
              const cell = matrix.find(m => m.sector_a === a && m.sector_b === b)
              const r = cell?.corr
              const color = (r ?? 0) < 0 ? 'var(--down)' : 'var(--gold)'
              return <td key={b} style={{ background: `color-mix(in srgb, ${color} ${Math.abs(r ?? 0) * 37}%, var(--bg))` }}>
                {num(r)}<small>{cell ? cell.pairs + ' '+t('ngày') : '—'}</small>
              </td>
            })}
          </tr>)}</tbody>
        </table></div>}
      <p className="rs-note">{t('Hệ số gần +1 cho thấy hai ngành thường biến động cùng chiều. Mỗi cặp cần ít nhất 20 ngày chung.')}</p>
    </section>
  </Board>
}

const metrics = [
  { key: 'tvl', label: 'TVL', status: 'tvl_status' },
  { key: 'fees', label: 'Phí 30 ngày', status: 'fees_30d_status' },
  { key: 'revenue', label: 'Doanh thu 30 ngày', status: 'revenue_30d_status' },
] as const
const metricLabels: Record<string, string> = {
  ok: 'Đủ dữ liệu', partial: 'Thiếu thành phần', unavailable: 'Thiếu dữ liệu',
  source_unavailable: 'Thiếu nguồn', not_configured: 'Chưa cấu hình', source_error: 'Lỗi nguồn',
}

export function metricTotal(values: Amount[]) {
  const valid = values.filter(value => value != null)
  return { count: valid.length, total: valid.length ? valid.reduce((sum, v) => sum + v, 0) : null }
}

export function Defi({ data, onSymbol }: PageProps) {
  const [sector, setSector] = useState('')
  const [date, setDate] = useState('')
  const [metric, setMetric] = useState<typeof metrics[number]['key']>('tvl')
  const dates = [...new Set(data.defi.map(r => r.day))].sort().reverse()
  if (!dates.length) return <section className="panel muted">{t('Chưa có dữ liệu DefiLlama.')}</section>
  const day = dates.includes(date) ? date : dates[0]
  const rows = data.defi.filter(r => r.day === day && (!sector || r.sector === sector))
    .sort((a, b) => (b[metric] ?? -1) - (a[metric] ?? -1))
  const peak = rows[0]?.[metric]
  return <div className="research rs-stack">
    <div className="rs-controls">
      <h2>DefiLlama · USD</h2>
      <SectorFilter items={data.defi} value={sector} onChange={setSector} />
      <select aria-label={t('Ngày snapshot DeFi')} value={day} onChange={e => setDate(e.target.value)}>
        {dates.map(day => <option key={day} value={day}>{dateLabel(day)} UTC</option>)}
      </select>
    </div>
    <Board id="defi">
    <div className="kpis rs-totals">{metrics.map(({ key, label }) => {
      const { count, total } = metricTotal(rows.map(r => r[key]))
      return <article key={key} className="kpi">
        <label>{t(label)}</label><strong>{compact(total)}</strong>
        <small>USD · {count}/{rows.length} {t('mã có dữ liệu')}</small>
      </article>
    })}</div>
    <section className="panel">
      <div className="panel-head">
        <h2>{t('Chỉ số theo mã')}</h2>
        <div className="tabs" role="group" aria-label={t('Xếp giảm dần theo')}>
          {metrics.map(({ key, label }) => <button key={key} className={metric === key ? 'active' : ''}
            aria-pressed={metric === key} onClick={() => setMetric(key)}>{t(label)}</button>)}
        </div>
      </div>
      <p className="rs-note">{t('Ngày quan sát có thể khác ngày chốt điểm. Tổng theo mã có thể tính trùng giao thức. Dấu — biểu thị thiếu số liệu.')}</p>
      {!rows.length ? <p className="muted">{t('Không có mã phù hợp trong ngày này.')}</p> :
        <div className="table-wrap"><table aria-label={t('Chỉ số DeFi bằng USD')}>
          <thead><tr><th>{t('Tài sản')}</th><th>{t('Ngành')}</th>{metrics.map(m =>
            <th key={m.key} aria-sort={metric === m.key ? 'descending' : undefined}>{t(m.label)}{metric === m.key && ' ↓'}</th>)}</tr></thead>
          <tbody>{rows.map(r => <tr key={r.symbol}>
            <td>{data.assets.some(a => a.symbol === r.symbol) ? <AssetLink symbol={r.symbol} onSymbol={onSymbol} /> : r.symbol}</td>
            <td>{r.sector}</td>
            {metrics.map(({ key, status }) => {
              const value = r[key]
              return <td key={key}>
                <div className="rs-amount" title={num(value)}>
                  {metric === key && value != null && peak != null && peak > 0 &&
                    <span className="rs-track"><i style={{ width: value / peak * 100 + '%' }} /></span>}
                  {compact(value)}
                </div>
                <small className={r[status] === 'ok' ? 'muted' : 'rs-alert'} title={r[status]}>
                  {t(metricLabels[r[status]] ?? r[status])}
                </small>
              </td>
            })}
          </tr>)}</tbody>
        </table></div>}
    </section>
    </Board>
  </div>
}

export function comparePrices(bars: Bar[], symbols: string[], end: string, period: number) {
  const dates = calendar(end, period)
  const closes = symbols.map(symbol => prices(bars, symbol, dates))
  const shared = dates.map((_, day) => closes.every(values => values[day] != null))
  const series = closes.map((values, index) => {
    const stats = analyzeCloses(values)
    const { first } = stats
    return {
      symbol: symbols[index], ...stats,
      values: values.map((value, i) => shared[i] && first != null && value != null ? value / first - 1 : null),
    }
  })
  return { dates, series, ready: shared[0] && shared[period], coverage: shared.filter(Boolean).length }
}

const colors = ['#efbd67', '#69b6fb', '#5ed7b2', '#e88299', '#c8a1fc']

export function Compare({ data, symbol, onSymbol }: PageProps) {
  const [period, setPeriod] = useState(30)
  const symbols = data.assets.map(a => a.symbol)
  const [picks, setSelected] = useState<string[]>([])
  if (symbols.length < 2) return <section className="panel muted">{t('Cần ít nhất hai tài sản để so sánh.')}</section>
  const valid = picks.filter(s => symbols.includes(s))
  const selected = valid.length >= 2 ? valid :
    [...new Set([...valid, symbol, 'BTC', 'ETH', ...symbols])].filter(s => symbols.includes(s)).slice(0, 2)
  const available = symbols.filter(s => !selected.includes(s))
  const { dates, series, ready, coverage } = comparePrices(data.bars, selected, data.release, period)
  return <Board id="compare" className="research rs-stack">
    <section className="panel">
      <div className="rs-controls">
        {selected.map((s, i) => <div className="rs-choice" key={i} style={{ borderBottomColor: colors[i] }}>
          <Coin symbol={s} size={21} />
          <select aria-label={t('Tài sản')+' ' + (i + 1)} value={s} onChange={e => setSelected(selected.map((v, j) => j === i ? e.target.value : v))}>
            {[s, ...available].map(name => <option key={name}>{name}</option>)}
          </select>
          {selected.length > 2 && <button aria-label={t('Bỏ')+' ' + s} onClick={() => setSelected(selected.filter(name => name !== s))}><X size={15} /></button>}
        </div>)}
        {selected.length < 5 && available.length > 0 &&
          <select aria-label={t('Thêm tài sản')} value="" onChange={e => setSelected([...selected, e.target.value])}>
            <option value="" disabled>{t('+ Thêm mã')}</option>
            {available.map(name => <option key={name}>{name}</option>)}
          </select>}
        <div className="tabs">{[7, 30, 90].map(n =>
          <button key={n} className={period === n ? 'active' : ''} aria-pressed={period === n} onClick={() => setPeriod(n)}>{n}{t('N')}</button>
        )}</div>
      </div>
      <div className="panel-head rs-period"><h2>{t('Lợi suất từ đầu kỳ')}</h2>
        <span className="muted">Binance Spot · {dateLabel(dates[0])} – {dateLabel(data.release)} UTC</span>
      </div>
      {ready ? <Chart height={345} label={t('Lợi suất từ giá đóng cửa đầu kỳ của')+' ' + selected.join(', ')} option={{
        color: colors,
        grid: { top: 16, left: 8, right: 22, bottom: 8, containLabel: true },
        tooltip: { trigger: 'axis', valueFormatter: n => typeof n === 'number' ? pct(n / 100) : '—' },
        xAxis: { type: 'category', boundaryGap: false, data: dates, axisLabel: { formatter: shortDate, hideOverlap: true } },
        yAxis: { type: 'value', axisLabel: { formatter: '{value}%' } },
        series: series.map((s, i) => ({
          name: s.symbol, type: 'line', connectNulls: false,
          symbol: 'circle', symbolSize: period === 7 ? 6 : 3, showAllSymbol: true,
          lineStyle: { width: 2, type: i % 2 ? 'dashed' : 'solid' },
          data: s.values.map(v => v == null ? '-' : v * 100),
        })),
      }} /> : <p className="rs-note" role="status">{t('Thiếu giá đầu hoặc cuối kỳ. Hãy đổi mã hoặc chọn kỳ khác.')}</p>}
      <p className="rs-note">{coverage}/{dates.length} {t('ngày đủ giá cho cả nhóm. Mỗi đường bắt đầu từ 0% và ngắt tại ngày thiếu giá.')}</p>
    </section>
    <section className="panel">
      <div className="panel-head"><h2>{t('Hiệu suất và rủi ro theo mã')}</h2><span className="muted">{t('Giá đóng cửa · USDT')}</span></div>
      <div className="table-wrap"><table aria-label={t('Thống kê từng tài sản')}>
        <thead><tr><th>{t('Mã')}</th><th>{t('Đầu kỳ')}</th><th>{t('Cuối kỳ')}</th><th>{t('Lợi suất')}</th><th>{t('Biến động ngày')}</th><th>{t('Sụt giảm lớn nhất')}</th><th>{t('Số ngày')}</th></tr></thead>
        <tbody>{series.map((s, i) => <tr key={s.symbol}>
          <td><span className="rs-identity"><i className="rs-dot" style={{ background: colors[i] }} /><AssetLink symbol={s.symbol} onSymbol={onSymbol} /></span></td>
          <td>{price(s.first)}</td><td>{price(s.last)}</td><td>{delta(s.change)}</td>
          <td>{pct(s.volatility).replace(/^\+/, '')}</td><td>{delta(s.drawdown)}</td><td>{s.days}/{period}</td>
        </tr>)}</tbody>
      </table></div>
      <p className="rs-note">{t('Biến động là độ lệch chuẩn mẫu của lợi suất từ hai ngày liên tiếp. Sụt giảm tính từ đỉnh đến đáy sau đó, chỉ khi đủ giá cả kỳ.')}</p>
    </section>
  </Board>
}
