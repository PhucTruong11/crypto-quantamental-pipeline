import { Board } from './Board'
import { SlidingTabs, usePriceWindow } from './SectionTabs'
import { t } from './i18n'
import { useMemo, useRef, useState } from 'react'
import { createColumnHelper, flexRender, getCoreRowModel, getSortedRowModel, useReactTable, type SortingState } from '@tanstack/react-table'
import { ArrowDown, ArrowUp, ArrowUpDown, Bookmark, LayoutGrid, List, RotateCcw, Search, Star, X } from 'lucide-react'
import type { Asset, Bar, PageProps } from './types'
import { Chart, noirPalette } from './Chart'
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

const presetKey = 'quantvision.screener.presets'
const initialFilters = { search: '', sector: '', status: '', watched: false }
const defaultOrder = [{ id: 'sector', desc: false }, { id: 'position', desc: false }]
type Preset = typeof initialFilters & { name: string, sorting: SortingState }

export function parsePresets(raw: string): Preset[] {
  let saved
  try { saved = JSON.parse(raw) } catch { return [] }
  if (!Array.isArray(saved)) return []
  const valid = new Map<string, Preset>()
  const ids = new Set(columns.map(c => c.id ?? ('accessorKey' in c ? c.accessorKey : '')))
  for (const preset of saved) {
    if (typeof preset?.name !== 'string' || !preset.name.trim() || preset.name.length > 32 ||
        typeof preset.search !== 'string' || typeof preset.sector !== 'string' || typeof preset.watched !== 'boolean' ||
        typeof preset.status !== 'string' || (preset.status && !Object.hasOwn(rankLabels, preset.status)) ||
        !Array.isArray(preset.sorting) || !preset.sorting.every((s: SortingState[number]) => ids.has(s?.id) && typeof s.desc === 'boolean')) continue
    valid.set(preset.name, preset)
  }
  return [...valid.values()]
}

export function Screener({ data, onSymbol, watchlist, toggleWatch }: PageProps) {
  const [filters, setFilters] = useState(initialFilters)
  const { search, sector, status, watched } = filters
  const [presets, setPresets] = useState<Preset[]>(() => {
    try { return parsePresets(localStorage.getItem(presetKey) ?? '[]') } catch { return [] }
  })
  const [draft, setDraft] = useState<string | null>(null)
  const [storageError, setStorageError] = useState(false)
  const saveButton = useRef<HTMLButtonElement>(null)
  const [cards, setCards] = useState(() => typeof window !== 'undefined' && window.matchMedia('(max-width: 760px)').matches)
  const filtered = useMemo(() => data.assets.filter(a =>
    (!watched || watchlist.includes(a.symbol)) && (!sector || a.sector === sector) && (!status || a.status === status) &&
    (a.symbol + ' ' + (names[a.symbol] ?? '')).toUpperCase().includes(search.trim().toUpperCase())
  ), [data.assets, sector, status, search, watched, watchlist])
  const table = useReactTable({
    columns, data: filtered, getRowId: a => a.symbol,
    getCoreRowModel: getCoreRowModel(), getSortedRowModel: getSortedRowModel(),
    initialState: { sorting: defaultOrder },
    defaultColumn: { sortUndefined: 'last', sortingFn: 'basic' }, renderFallbackValue: '—',
  })
  const rows = table.getRowModel().rows
  const sorting = table.getState().sorting
  const primary = sorting[0]
  const sameOrder = (order: SortingState) => order.length === sorting.length &&
    order.every(({ id, desc }, i) => id === sorting[i].id && desc === sorting[i].desc)
  const sortedBy = sorting.length === 1 ? primary.id : sameOrder(defaultOrder) ? '' : 'custom'
  const active = presets.find(p => p.search === search && p.sector === sector && p.status === status &&
    p.watched === watched && sameOrder(p.sorting))

  function closeForm() {
    setDraft(null)
    saveButton.current?.focus()
  }
  function persist(next: Preset[]) {
    try {
      localStorage.setItem(presetKey, JSON.stringify(next))
      setPresets(next)
      setStorageError(false)
      closeForm()
    } catch { setStorageError(true) }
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
    <div className="rs-controls rs-filters">
      <label className="rs-search"><Search size={16} />
        <input type="search" aria-label={t('Tìm mã')} placeholder={t('Tìm mã hoặc tên…')} value={search} onChange={e => setFilters({ ...filters, search: e.target.value })} />
      </label>
      <SectorFilter items={data.assets} value={sector} onChange={sector => setFilters({ ...filters, sector })} />
      <select aria-label={t('Trạng thái xếp hạng')} value={status} onChange={e => setFilters({ ...filters, status: e.target.value })}>
        <option value="">{t('Mọi trạng thái')}</option>
        {Object.entries(rankLabels).map(([key, name]) => <option key={key} value={key}>{t(name)}</option>)}
      </select>
      <button className="btn" aria-pressed={watched} onClick={() => setFilters({ ...filters, watched: !watched })}>
        <Star size={15} fill={watched ? 'currentColor' : 'none'} />{t('Chỉ mã theo dõi')}
      </button>
      <button className="btn" onClick={() => { setFilters(initialFilters); table.resetSorting(); setDraft(null) }}>
        <RotateCcw size={14} />{t('Đặt lại')}
      </button>
      <button className="btn" ref={saveButton} aria-expanded={draft !== null} onClick={() => setDraft(draft === null ? '' : null)}>
        <Bookmark size={15} />{t('Lưu bộ lọc')}
      </button>
      <SlidingTabs>
        <button aria-label={t('Danh sách')} aria-pressed={!cards} className={!cards ? 'active' : ''} onClick={() => setCards(false)}><List size={17} /></button>
        <button aria-label={t('Dạng thẻ')} aria-pressed={cards} className={cards ? 'active' : ''} onClick={() => setCards(true)}><LayoutGrid size={17} /></button>
      </SlidingTabs>
    </div>
    {draft !== null && <form className="rs-save" onKeyDown={e => { if (e.key === 'Escape') closeForm() }}
      onSubmit={e => {
        e.preventDefault()
        const name = draft.trim()
        if (name) persist([{ ...filters, name, sorting }, ...presets.filter(p => p.name !== name)])
      }}>
      <input autoFocus aria-label={t('Tên bộ lọc')} placeholder={t('Tên bộ lọc')} maxLength={32}
        value={draft} onChange={e => setDraft(e.target.value)} />
      <button className="btn primary" disabled={!draft.trim()}>{presets.some(p => p.name === draft.trim()) ? t('Cập nhật') : t('Lưu')}</button>
      <button className="btn" type="button" onClick={closeForm}>{t('Hủy')}</button>
    </form>}
    {storageError && <p className="rs-note" role="alert">{t('Không lưu được bộ lọc trên trình duyệt này.')}</p>}
    {!!presets.length && <div className="rs-presets" role="group" aria-label={t('Bộ lọc đã lưu')}>
      {presets.map(p => <span key={p.name}>
        <button aria-pressed={p === active} onClick={() => {
          setFilters({ search: p.search, sector: p.sector, status: p.status, watched: p.watched })
          table.setSorting(p.sorting)
          setDraft(null)
        }}>{p.name}</button>
        <button aria-label={t('Xóa bộ lọc')+' '+p.name} onClick={() => persist(presets.filter(item => item !== p))}><X size={14}/></button>
      </span>)}
    </div>}
    {cards && <div className="rs-card-sort">
      <label>{t('Sắp xếp theo')}
        <select value={sortedBy} onChange={e => {
          const id = e.target.value
          if (id) table.setSorting([{ id, desc: ['score', 'factors', 'ret_7d', 'ret_30d', 'snapshot'].includes(id) }])
          else table.resetSorting()
        }}>
          <option value="">{t('Mặc định')}</option>
          {sortedBy === 'custom' && <option value="custom" disabled>{t(sorting.length ? 'Nhiều cột' : 'Chưa sắp xếp')}</option>}
          {table.getFlatHeaders().map(h => <option key={h.id} value={h.id}>{t(h.column.columnDef.header as string)}</option>)}
        </select>
      </label>
      <button className="btn" aria-label={t('Đảo thứ tự')} disabled={sorting.length !== 1}
        title={sorting.length === 1 ? t(primary.desc ? 'Giảm dần' : 'Tăng dần') : undefined}
        onClick={() => table.setSorting([{ ...primary, desc: !primary.desc }])}>
        {primary?.desc ? <ArrowDown size={16}/> : <ArrowUp size={16}/>}
      </button>
    </div>}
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

const metricLabels: Record<string, string> = {
  ok: 'Đủ dữ liệu', partial: 'Thiếu thành phần', unavailable: 'Thiếu dữ liệu',
  unmapped: 'Chưa ánh xạ', empty: 'Nguồn trả về rỗng', missing: 'Thiếu dữ liệu',
  source_unavailable: 'Thiếu nguồn', not_configured: 'Chưa cấu hình', source_error: 'Lỗi nguồn',
}

export function metricTotal(values: Amount[]) {
  const valid = values.filter(value => value != null)
  return { count: valid.length, total: valid.length ? valid.reduce((sum, v) => sum + v, 0) : null }
}

export function Defi({ data, onSymbol }: PageProps) {
  const [sector, setSector] = useState('')
  const [date, setDate] = useState('')
  const [history,setHistory]=useState(false)
  const daily=!!data.defi_history?.length && (history || !data.defi.length)
  const metrics = [
    { key: 'tvl', label: 'TVL' },
    { key: 'fees', label: daily?'Phí ngày':'Phí 30 ngày' },
    { key: 'revenue', label: daily?'Doanh thu ngày':'Doanh thu 30 ngày' },
  ] as const
  const [metric, setMetric] = useState<typeof metrics[number]['key']>('tvl')
  const columns=metrics.toSorted((a,b)=>Number(b.key===metric)-Number(a.key===metric))
  const source=daily?data.defi_history!:data.defi
  const dates = [...new Set(source.map(r => r.day))].sort().reverse()
  if (!dates.length) return <section className="panel muted">{t('Chưa có dữ liệu DefiLlama.')}</section>
  const day = dates.includes(date) ? date : dates[0]
  const sectors = new Map(data.assets.map(a=>[a.symbol,a.sector]))
  const rows = source.filter(r=>r.day===day).map(r=>'sector' in r
    ? {...r,fees_status:r.fees_30d_status,revenue_status:r.revenue_30d_status}
    : {...r,sector:sectors.get(r.symbol)??'—'})
    .filter(r=>!sector || r.sector===sector)
    .sort((a, b) => (b[metric] ?? -Infinity) - (a[metric] ?? -Infinity))
  const peak = Math.max(0,...rows.map(r=>Math.abs(r[metric]??0)))
  return <div className="research rs-stack">
    <div className="rs-controls">
      <h2>DefiLlama · USD</h2>
      {!!data.defi_history?.length&&!!data.defi.length&&<SlidingTabs label={t('Nguồn DeFi')}>
        {[false,true].map(mode=><button key={String(mode)} aria-pressed={daily===mode}
          onClick={()=>{if(mode!==daily){setHistory(mode);setDate('');setSector('')}}}>
          {mode?t('Lịch sử DeFi'):t('Bản chụp')}</button>)}
      </SlidingTabs>}
      <SectorFilter items={daily?data.assets:data.defi} value={sector} onChange={setSector} />
      <select aria-label={daily?t('Ngày lịch sử DeFi'):t('Ngày snapshot DeFi')} value={day} onChange={e => setDate(e.target.value)}>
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
        <SlidingTabs label={t('Xếp giảm dần theo')}>
          {metrics.map(({ key, label }) => <button key={key} className={metric === key ? 'active' : ''}
            aria-pressed={metric === key} onClick={() => setMetric(key)}>{t(label)}</button>)}
        </SlidingTabs>
      </div>
      <p className="rs-note">{daily?t('Dữ liệu hồi cứu theo ngày UTC và ngành hiện tại. Nguồn có thể điều chỉnh lại số liệu. Tổng theo mã có thể tính trùng giao thức.'):
        t('Ngày quan sát có thể khác ngày chốt điểm. Tổng theo mã có thể tính trùng giao thức. Dấu — biểu thị thiếu số liệu.')}</p>
      {!rows.length ? <p className="muted">{t('Không có mã phù hợp trong ngày này.')}</p> :
        <div className="table-wrap"><table aria-label={t('Chỉ số DeFi bằng USD')}>
          <thead><tr><th>{t('Tài sản')}</th>{columns.map(m =>
            <th key={m.key} aria-sort={metric === m.key ? 'descending' : undefined}>{t(m.label)}{metric === m.key && ' ↓'}</th>)}<th>{t('Ngành')}</th></tr></thead>
          <tbody>{rows.map(r => <tr key={r.symbol}>
            <td>{sectors.has(r.symbol) ? <AssetLink symbol={r.symbol} onSymbol={onSymbol} /> : r.symbol}</td>
            {columns.map(({ key }) => {
              const status = `${key}_status` as const
              const value = r[key]
              return <td key={key}>
                <div className="rs-amount" title={num(value)}>
                  {metric === key && value != null && peak > 0 &&
                    <span className="rs-track"><i style={{ width: Math.abs(value) / peak * 100 + '%',background:value<0?'var(--down)':undefined }} /></span>}
                  {compact(value)}
                </div>
                <small className={r[status] === 'ok' ? 'muted' : 'rs-alert'} title={r[status]}>
                  {t(metricLabels[r[status]] ?? r[status])}
                </small>
              </td>
            })}
            <td>{r.sector}</td>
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

export function Compare({ data, symbol, onSymbol }: PageProps) {
  const colors = noirPalette()?.series ?? ['#efbd67', '#69b6fb', '#5ed7b2', '#e88299', '#c8a1fc']
  const [period, setPeriod, periods] = usePriceWindow(data,30,[7,30,90])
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
        <SlidingTabs>{periods.map(n =>
          <button key={n} className={period === n ? 'active' : ''} aria-pressed={period === n} onClick={() => setPeriod(n)}>{n>365?'MAX':n+t('N')}</button>
        )}</SlidingTabs>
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
          symbol: 'circle', symbolSize: period === 7 ? 6 : 3, showSymbol: period <= 90, showAllSymbol: true,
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
