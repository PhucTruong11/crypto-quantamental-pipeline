import { useEffect, useRef, useState, type ReactNode } from 'react'
import {
  AlertTriangle,
  ArrowUpRight,
  CheckCircle2,
  ChevronDown,
  ChevronRight,
  Columns2,
  CornerDownRight,
  KeyRound,
  Plus,
  RefreshCw,
  RotateCcw,
  Send,
  ShieldCheck,
  Sparkles,
  Square,
  Trash2,
  X,
} from 'lucide-react'
import type { EChartsOption } from 'echarts'
import { Chart } from './Chart'
import { t } from './i18n'
import './copilot.css'

export interface CopilotProvider {
  id: string
  label: string
  default_model: string
  models: string[]
}

export interface CopilotPreset {
  id: string
  label_vi: string
  label_en: string
  tool: string
}

export interface CopilotMeta {
  enabled: boolean
  harness_version: string
  prompt_revision: string
  ml_tool_enabled: boolean
  server_key_configured: boolean
  providers: CopilotProvider[]
  presets: CopilotPreset[]
}

export interface ToolOutputItem {
  tool_name: string
  status: string
  title: string
  metrics: Record<string, unknown>
  rows: Record<string, unknown>[]
  warnings: string[]
  sources: string[]
}

export interface RelatedLink {
  hash: string
  label_vi: string
  label_en: string
  symbol?: string
}

export interface FollowUpItem {
  label_vi: string
  label_en: string
  question_vi: string
  question_en: string
}

export interface CopilotChartSpec {
  kind: 'bar'
  title_vi: string
  title_en: string
  unit: string
  categories: string[]
  values: number[]
}

export interface CopilotResult {
  request_id: string
  mode: 'deterministic' | 'llm_grounded' | 'fallback_deterministic' | 'rejected'
  answer: string
  warnings: string[]
  evidence: ToolOutputItem[]
  tool_calls: {tool_name: string; status: string; cached: boolean; duration_ms: number}[]
  citations: {source: string; scope?: string | null; release_id?: string | null; as_of_utc?: string | null; publish_health?: string | null}[]
  related_links?: RelatedLink[]
  follow_ups?: FollowUpItem[]
  chart_specs?: CopilotChartSpec[]
  token_usage?: {prompt_tokens?: number; completion_tokens?: number; total_tokens?: number}
  versions: {
    harness_version: string
    source: string
    provider: string
    model: string
    release_ids: Record<string, string>
    cutoffs: Record<string, string>
    publish_health: Record<string, string>
  }
  latency_ms: number
  fallback_reason?: string | null
}

export interface ByokConfig {
  provider: string
  model: string
  apiKey: string
}

export interface CompareSlotConfig {
  id: string
  enabled: boolean
  provider: string
  model: string
  apiKey: string
}

export const BYOK_STORAGE_KEY = 'quantvision.copilot.byok'
export const BYOK_SLOTS_STORAGE_KEY = 'quantvision.copilot.slots'

const DEFAULT_PROVIDERS: CopilotProvider[] = [
  {id: 'gemini', label: 'Google AI Studio (Gemini API)', default_model: 'gemini-3.5-flash-lite',
    models: ['gemini-3.5-flash-lite', 'gemini-3.1-flash-lite', 'gemini-flash-lite-latest', 'gemini-3.5-flash', 'gemini-3.8-flash', 'gemma-4-26b-a4b-it']},
  {id: 'groq', label: 'Groq Cloud (OpenAI-compatible)', default_model: 'openai/gpt-oss-20b',
    models: ['openai/gpt-oss-20b', 'qwen/qwen3.8-27b', 'openai/gpt-oss-120b']},
  {id: 'xai', label: 'xAI Grok API', default_model: 'grok-3-mini', models: ['grok-3-mini', 'grok-3']},
  {id: 'openrouter', label: 'OpenRouter', default_model: 'google/gemini-2.5-flash-lite',
    models: ['google/gemini-2.5-flash-lite', 'meta-llama/llama-3.3-70b-instruct:free']},
  {id: 'openai', label: 'OpenAI API', default_model: 'gpt-4.1-mini', models: ['gpt-4.1-mini', 'gpt-4o-mini']},
]

const DEFAULT_PRESETS: CopilotPreset[] = [
  {id: 'explain_screener', label_vi: 'Giải thích điểm & nhân tố Screener', label_en: 'Explain Screener score & factors', tool: 'explain_screener_score'},
  {id: 'market_orderflow', label_vi: 'Dòng tiền & Orderflow 24h', label_en: '24h Market & Orderflow', tool: 'get_market_orderflow'},
  {id: 'defi_options', label_vi: 'Chỉ số DeFi & Quyền chọn Deribit', label_en: 'DeFi fundamentals & Deribit options', tool: 'get_defi_and_options'},
  {id: 'data_quality', label_vi: 'Độ mới dữ liệu & sức khỏe release', label_en: 'Data freshness & release health', tool: 'get_data_quality'},
  {id: 'sector_ranking', label_vi: 'Xếp hạng ngành & Top Screener', label_en: 'Sector strength & Top Screener', tool: 'get_sector_and_ranking'},
  {id: 'metric_glossary', label_vi: 'Định nghĩa chỉ số & quy tắc tính', label_en: 'Metric definitions & scoring rules', tool: 'get_metric_definition'},
  {id: 'risk_correlation', label_vi: 'Rủi ro VaR, Drawdown & Tương quan', label_en: 'Risk VaR, Drawdown & Correlation', tool: 'get_risk_and_correlation'},
  {id: 'asset_filter', label_vi: 'Lọc tài sản đa điều kiện', label_en: 'Multi-factor asset screen', tool: 'screen_assets_by_filter'},
]

export function defaultCompareSlots(primary?: ByokConfig): CompareSlotConfig[] {
  return [
    {
      id: 'slot-1',
      enabled: true,
      provider: primary?.provider || 'gemini',
      model: primary?.model || 'gemini-3.5-flash-lite',
      apiKey: primary?.apiKey || '',
    },
    {
      id: 'slot-2',
      enabled: true,
      provider: 'groq',
      model: 'openai/gpt-oss-20b',
      apiKey: '',
    },
    {
      id: 'slot-3',
      enabled: false,
      provider: 'openrouter',
      model: 'google/gemini-2.5-flash-lite',
      apiKey: '',
    },
  ]
}

export function loadByokConfig(storage: Pick<Storage, 'getItem'> | null = typeof sessionStorage !== 'undefined' ? sessionStorage : null): ByokConfig {
  try {
    const raw = storage?.getItem(BYOK_STORAGE_KEY)
    if (raw) {
      const parsed = JSON.parse(raw) as Partial<ByokConfig>
      if (typeof parsed.provider === 'string') {
        return {
          provider: parsed.provider,
          model: typeof parsed.model === 'string' ? parsed.model : '',
          apiKey: typeof parsed.apiKey === 'string' ? parsed.apiKey : '',
        }
      }
    }
  } catch { /* sessionStorage unavailable */ }
  return {provider: 'gemini', model: 'gemini-3.5-flash-lite', apiKey: ''}
}

export function saveByokConfig(config: ByokConfig, storage: Pick<Storage, 'setItem' | 'removeItem'> | null = typeof sessionStorage !== 'undefined' ? sessionStorage : null): void {
  try {
    if (!storage) return
    if (!config.apiKey.trim()) {
      storage.removeItem(BYOK_STORAGE_KEY)
    } else {
      storage.setItem(BYOK_STORAGE_KEY, JSON.stringify(config))
    }
  } catch { /* sessionStorage unavailable */ }
}

export function loadCompareSlots(
  storage: Pick<Storage, 'getItem'> | null = typeof sessionStorage !== 'undefined' ? sessionStorage : null,
): CompareSlotConfig[] {
  const base = defaultCompareSlots(loadByokConfig(storage))
  try {
    const raw = storage?.getItem(BYOK_SLOTS_STORAGE_KEY)
    if (!raw) return base
    const parsed = JSON.parse(raw) as Partial<CompareSlotConfig>[]
    if (!Array.isArray(parsed)) return base
    return base.map((fallback, idx) => {
      const item = parsed[idx]
      if (!item || typeof item !== 'object') return fallback
      return {
        id: fallback.id,
        enabled: idx < 2 ? true : Boolean(item.enabled),
        provider: typeof item.provider === 'string' ? item.provider : fallback.provider,
        model: typeof item.model === 'string' ? item.model : fallback.model,
        apiKey: typeof item.apiKey === 'string' ? item.apiKey : '',
      }
    })
  } catch {
    return base
  }
}

export function saveCompareSlots(
  slots: CompareSlotConfig[],
  storage: Pick<Storage, 'setItem' | 'removeItem'> | null = typeof sessionStorage !== 'undefined' ? sessionStorage : null,
): void {
  try {
    if (!storage) return
    const anyKeyOrThird = slots.some(s => s.apiKey.trim().length > 0) || Boolean(slots[2]?.enabled)
    if (!anyKeyOrThird) {
      storage.removeItem(BYOK_SLOTS_STORAGE_KEY)
    } else {
      storage.setItem(BYOK_SLOTS_STORAGE_KEY, JSON.stringify(slots))
    }
  } catch { /* sessionStorage unavailable */ }
}

export function fallbackHintText(reason?: string | null): string {
  if (!reason) return ''
  if (reason === 'model_not_found') return t('Model không khả dụng trên key này — bấm Tải model để chọn model đang mở.')
  if (reason === 'rate_limited') return t('API key cá nhân đang chạm giới hạn tốc độ (429) — đã tự hạ cấp sang dữ liệu chuẩn.')
  if (reason === 'timeout') return t('Model phản hồi quá 20s (thường do bật thinking nặng) — nên chọn model nhẹ như flash-lite hoặc gpt-oss-20b.')
  if (reason === 'auth_error') return t('API key không hợp lệ (401/403) — kiểm tra lại khóa hoặc chọn chế độ không cần key.')
  return ''
}

export function parseSseEvents(chunkBuffer: string): {events: Record<string, unknown>[]; remainder: string} {
  const events: Record<string, unknown>[] = []
  const parts = chunkBuffer.split('\n\n')
  const remainder = parts.pop() ?? ''
  for (const frame of parts) {
    for (const line of frame.split('\n')) {
      if (!line.startsWith('data: ')) continue
      try {
        events.push(JSON.parse(line.slice(6)) as Record<string, unknown>)
      } catch { /* skip malformed line */ }
    }
  }
  return {events, remainder}
}

interface Entry {
  id: string
  prompt: string
  result: CopilotResult
}

interface SlotRunState {
  slotId: string
  title: string
  status: 'running' | 'done' | 'error'
  stepText: string
  result: CopilotResult | null
  error: string
}

interface CompareTurn {
  id: string
  prompt: string
  slots: SlotRunState[]
}

export function buildMiniChartOption(spec: CopilotChartSpec): EChartsOption {
  const unit = spec.unit
  return {
    animation: false,
    grid: {left: 8, right: 12, top: 10, bottom: 24, containLabel: true},
    tooltip: {
      trigger: 'axis',
      axisPointer: {type: 'shadow'},
      valueFormatter: value => {
        const num = Number(value)
        if (!Number.isFinite(num)) return '—'
        const formatted = Math.abs(num) >= 1000
          ? num.toLocaleString('en-US', {maximumFractionDigits: 1})
          : String(Math.round(num * 100) / 100)
        return unit === '%' ? `${formatted}%` : `${formatted} ${unit}`
      },
    },
    xAxis: {
      type: 'category',
      data: spec.categories,
      axisLine: {lineStyle: {color: '#6b728055'}},
      axisTick: {show: false},
      axisLabel: {color: '#9ca3af', fontSize: 11},
    },
    yAxis: {
      type: 'value',
      splitLine: {lineStyle: {color: '#6b728024'}},
      axisLabel: {
        color: '#9ca3af',
        fontSize: 10,
        formatter: (val: number) => {
          if (Math.abs(val) >= 1e6) return `${(val / 1e6).toFixed(1)}M`
          if (Math.abs(val) >= 1e3) return `${(val / 1e3).toFixed(0)}K`
          return unit === '%' ? `${val}%` : String(val)
        },
      },
    },
    series: [{
      type: 'bar',
      barMaxWidth: 34,
      data: spec.values.map(v => ({
        value: v,
        itemStyle: {
          color: v < 0 ? '#e07a5f' : '#4ecdc4',
          borderRadius: v < 0 ? [0, 0, 4, 4] : [4, 4, 0, 0],
        },
      })),
    }],
  }
}

function formatCell(val: unknown): string {
  if (val === null || val === undefined) return '—'
  if (typeof val === 'number') {
    if (!Number.isFinite(val)) return '—'
    return Math.abs(val) >= 1000 ? val.toLocaleString('en-US', {maximumFractionDigits: 2}) : String(Math.round(val * 10000) / 10000)
  }
  if (Array.isArray(val)) return val.join(', ') || '—'
  return String(val)
}

function renderInlineMarkdown(text: string): ReactNode[] {
  const parts: ReactNode[] = []
  const re = /(\*\*[^*]+\*\*|`[^`]+`|<br\s*\/?>)/gi
  let last = 0
  let idx = 0
  for (const m of text.matchAll(re)) {
    const pos = m.index ?? 0
    if (pos > last) parts.push(text.slice(last, pos))
    const tok = m[0]
    if (tok.startsWith('**')) parts.push(<strong key={idx++}>{tok.slice(2, -2)}</strong>)
    else if (tok.startsWith('`')) parts.push(<code key={idx++}>{tok.slice(1, -1)}</code>)
    else parts.push(<br key={idx++}/>)
    last = pos + tok.length
  }
  if (last < text.length) parts.push(text.slice(last))
  return parts
}

function FormattedAnswer({text}: {text: string}) {
  const lines = text.split('\n')
  const blocks: ReactNode[] = []
  let i = 0
  let key = 0

  while (i < lines.length) {
    const trimmed = lines[i].trim()
    if (!trimmed) { i++; continue }

    if (trimmed.startsWith('|') && i + 1 < lines.length && /^\|[\s:|-]+\|?$/.test(lines[i + 1].trim())) {
      const parseRow = (row: string) => row.trim().replace(/^\|/, '').replace(/\|$/, '').split('|').map(c => c.trim())
      const headers = parseRow(lines[i])
      i += 2
      const bodyRows: string[][] = []
      while (i < lines.length && lines[i].trim().startsWith('|')) {
        bodyRows.push(parseRow(lines[i]))
        i++
      }
      blocks.push(
        <div key={key++} className="table-wrap copilot-md-table">
          <table>
            <thead><tr>{headers.map((h, hi) => <th key={hi}>{renderInlineMarkdown(h)}</th>)}</tr></thead>
            <tbody>
              {bodyRows.map((row, ri) => (
                <tr key={ri}>{headers.map((_, ci) => <td key={ci}>{renderInlineMarkdown(row[ci] ?? '')}</td>)}</tr>
              ))}
            </tbody>
          </table>
        </div>,
      )
      continue
    }

    if (/^(?:[-*]|\d+\.)\s+/.test(trimmed)) {
      const items: string[] = []
      while (i < lines.length && /^(?:[-*]|\d+\.)\s+/.test(lines[i].trim())) {
        items.push(lines[i].trim().replace(/^(?:[-*]|\d+\.)\s+/, ''))
        i++
      }
      blocks.push(
        <ul key={key++} className="copilot-md-list">
          {items.map((it, li) => <li key={li}>{renderInlineMarkdown(it)}</li>)}
        </ul>,
      )
      continue
    }

    const cleanLine = trimmed.replace(/^#{1,4}\s+/, '')
    const isHeading = /^#{1,4}\s+/.test(trimmed)
    blocks.push(
      isHeading
        ? <div key={key++} className="copilot-md-heading">{renderInlineMarkdown(cleanLine)}</div>
        : <p key={key++} className="copilot-md-p">{renderInlineMarkdown(cleanLine)}</p>,
    )
    i++
  }

  return <div className="copilot-answer-text">{blocks}</div>
}

interface SlotStatusMsg {
  state: 'idle' | 'testing' | 'ok' | 'err'
  text: string
}

export function Copilot({symbol, symbols, activeView, onNavigate}: {
  symbol: string
  symbols: string[]
  activeView?: string
  onNavigate?: (hash: string, sym?: string) => void
}) {
  const lang = typeof document !== 'undefined' && document.documentElement.lang === 'en' ? 'en' : 'vi'
  const [meta, setMeta] = useState<CopilotMeta>({
    enabled: true,
    harness_version: 'ai-harness/v0.3.0-core',
    prompt_revision: 'quant-copilot-prompt/v1',
    ml_tool_enabled: false,
    server_key_configured: false,
    providers: DEFAULT_PROVIDERS,
    presets: DEFAULT_PRESETS,
  })
  const [compareMode, setCompareMode] = useState(false)
  const [byok, setByok] = useState<ByokConfig>(() => loadByokConfig())
  const [slots, setSlots] = useState<CompareSlotConfig[]>(() => loadCompareSlots())
  const [fetchedModels, setFetchedModels] = useState<Record<string, string[]>>({})
  const [showByok, setShowByok] = useState(false)
  const [slotStatus, setSlotStatus] = useState<Record<string, SlotStatusMsg>>({})
  const [targetSymbol, setTargetSymbol] = useState(symbol)
  const [question, setQuestion] = useState('')
  const [busy, setBusy] = useState(false)
  const [stepStatus, setStepStatus] = useState('')
  const [errorMsg, setErrorMsg] = useState('')
  const [entries, setEntries] = useState<Entry[]>([])
  const [compareTurns, setCompareTurns] = useState<CompareTurn[]>([])
  const [openEvidence, setOpenEvidence] = useState<Record<string, boolean>>({})
  const abortsRef = useRef<AbortController[]>([])
  const tabIdRef = useRef<string>(
    typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function'
      ? crypto.randomUUID().slice(0, 12)
      : Math.random().toString(36).slice(2, 14),
  )

  useEffect(() => {
    setTargetSymbol(symbol)
  }, [symbol])

  useEffect(() => {
    let active = true
    fetch('/api/copilot/meta')
      .then(r => (r.ok ? r.json() : null))
      .then(data => {
        if (active && data && Array.isArray(data.providers)) setMeta(data as CopilotMeta)
      })
      .catch(() => { /* keep static defaults */ })
    return () => {
      active = false
      abortsRef.current.forEach(c => c.abort())
    }
  }, [])

  const activeProvider = meta.providers.find(p => p.id === byok.provider) ?? meta.providers[0] ?? DEFAULT_PROVIDERS[0]
  const effectiveModel = byok.model || activeProvider.default_model
  const hasKey = byok.apiKey.trim().length > 0
  const activeSlots = slots.filter(s => s.enabled)

  function modelsForProvider(providerId: string): string[] {
    const base = meta.providers.find(p => p.id === providerId)?.models ?? []
    const live = fetchedModels[providerId] ?? []
    return Array.from(new Set([...live, ...base]))
  }

  function updateByok(patch: Partial<ByokConfig>) {
    const next = {...byok, ...patch}
    setByok(next)
    saveByokConfig(next)
    setSlots(prev => {
      const updated = prev.map((s, idx) => idx === 0 ? {...s, provider: next.provider, model: next.model, apiKey: next.apiKey} : s)
      saveCompareSlots(updated)
      return updated
    })
    setSlotStatus(prev => ({...prev, 'slot-1': {state: 'idle', text: ''}}))
  }

  function updateSlot(slotId: string, patch: Partial<CompareSlotConfig>) {
    setSlots(prev => {
      const next = prev.map(s => s.id === slotId ? {...s, ...patch} : s)
      saveCompareSlots(next)
      if (slotId === 'slot-1') {
        const s1 = next[0]
        const synced: ByokConfig = {
          provider: s1.provider === 'deterministic' ? 'gemini' : s1.provider,
          model: s1.model,
          apiKey: s1.provider === 'deterministic' ? '' : s1.apiKey,
        }
        setByok(synced)
        saveByokConfig(synced)
      }
      return next
    })
    setSlotStatus(prev => ({...prev, [slotId]: {state: 'idle', text: ''}}))
  }

  async function testSlotKey(slotId: string, providerId: string, model: string, apiKey: string) {
    const cleanKey = apiKey.trim()
    if (!cleanKey && !meta.server_key_configured) return
    setSlotStatus(prev => ({...prev, [slotId]: {state: 'testing', text: t('Đang kiểm tra kết nối API…')}}))
    const headers: Record<string, string> = {
      'X-LLM-Provider': providerId,
      'X-LLM-Model': model,
    }
    if (cleanKey) headers['X-LLM-Api-Key'] = cleanKey
    try {
      const resp = await fetch('/api/copilot/test-key', {method: 'POST', headers})
      const data = await resp.json().catch(() => ({ok: false, code: `http_${resp.status}`, message: `HTTP ${resp.status}`}))
      if (resp.ok && data.ok) {
        setSlotStatus(prev => ({
          ...prev,
          [slotId]: {state: 'ok', text: `${t('Kết nối thành công')} · ${data.provider}:${data.model} (${data.latency_ms} ms)`},
        }))
      } else {
        const codeLabel = data.code === 'auth_error'
          ? t('Sai API key hoặc không đủ quyền (401/403)')
          : data.code === 'rate_limited'
            ? t('API key đang hết hạn mức (429)')
            : (data.message || data.detail || `HTTP ${resp.status}`)
        setSlotStatus(prev => ({...prev, [slotId]: {state: 'err', text: String(codeLabel)}}))
      }
    } catch {
      setSlotStatus(prev => ({...prev, [slotId]: {state: 'err', text: t('Không thể kết nối tới máy chủ kiểm tra key.')}}))
    }
  }

  async function fetchSlotModels(slotId: string, providerId: string, apiKey: string) {
    const cleanKey = apiKey.trim()
    if (!cleanKey || providerId === 'deterministic') return
    setSlotStatus(prev => ({...prev, [slotId]: {state: 'testing', text: t('Đang tải danh sách model…')}}))
    try {
      const resp = await fetch('/api/copilot/models', {
        method: 'POST',
        headers: {'X-LLM-Provider': providerId, 'X-LLM-Api-Key': cleanKey},
      })
      const data = await resp.json().catch(() => ({ok: false, models: [], message: `HTTP ${resp.status}`}))
      if (resp.ok && data.ok && Array.isArray(data.models)) {
        const liveList = data.models as string[]
        setFetchedModels(prev => ({...prev, [providerId]: liveList}))
        setSlotStatus(prev => ({
          ...prev,
          [slotId]: {state: 'ok', text: `${t('Đã tải')} ${liveList.length} model · ${providerId} (${data.latency_ms} ms)`},
        }))
      } else {
        setSlotStatus(prev => ({
          ...prev,
          [slotId]: {state: 'err', text: String(data.message || data.detail || `HTTP ${resp.status}`)},
        }))
      }
    } catch {
      setSlotStatus(prev => ({...prev, [slotId]: {state: 'err', text: t('Không thể kết nối tới máy chủ kiểm tra key.')}}))
    }
  }

  async function streamSingleCall(
    body: string,
    headers: Record<string, string>,
    signal: AbortSignal,
    onStep: (text: string) => void,
  ): Promise<CopilotResult> {
    const resp = await fetch('/api/copilot/stream', {method: 'POST', headers, body, signal})
    if (!resp.ok || !resp.body) {
      const err = await resp.json().catch(() => ({detail: `HTTP ${resp.status}`}))
      throw new Error(typeof err.detail === 'string' ? err.detail : `HTTP ${resp.status}`)
    }
    const reader = resp.body.getReader()
    const decoder = new TextDecoder()
    let buffer = ''
    let finalResult: CopilotResult | null = null

    while (true) {
      const {done, value} = await reader.read()
      if (done) break
      buffer += decoder.decode(value, {stream: true})
      const parsed = parseSseEvents(buffer)
      buffer = parsed.remainder
      for (const evt of parsed.events) {
        if (evt.type === 'status' && typeof evt.content === 'string') {
          onStep(evt.content)
        } else if (evt.type === 'result' && evt.data && typeof evt.data === 'object') {
          finalResult = evt.data as CopilotResult
        } else if (evt.type === 'error' && typeof evt.content === 'string') {
          throw new Error(evt.content)
        }
      }
    }
    if (!finalResult) throw new Error(t('Không thể kết nối tới QuantVision Copilot.'))
    return finalResult
  }

  async function runCompareQuery(promptText: string, presetId?: string) {
    if (busy) return
    const trimmed = promptText.trim()
    if (!trimmed && !presetId) return
    abortsRef.current.forEach(c => c.abort())
    const controllers = activeSlots.map(() => new AbortController())
    abortsRef.current = controllers
    setBusy(true)
    setErrorMsg('')

    const turnId = `cmp-${Date.now()}`
    const promptLabel = presetId
      ? `${targetSymbol} · ${(meta.presets.find(p => p.id === presetId)?.[lang === 'en' ? 'label_en' : 'label_vi'] ?? presetId)}`
      : trimmed

    const initialSlots: SlotRunState[] = activeSlots.map((slot, idx) => {
      const provSpec = meta.providers.find(p => p.id === slot.provider)
      const modelName = slot.model || provSpec?.default_model || 'rule-engine'
      const useByok = slot.provider !== 'deterministic' && slot.apiKey.trim().length > 0 && !presetId
      const title = useByok
        ? `${t('Cửa sổ')} ${idx + 1} · ${slot.provider}:${modelName}`
        : `${t('Cửa sổ')} ${idx + 1} · ${t('Không cần key (Rule-Engine)')}`
      return {
        slotId: slot.id,
        title,
        status: 'running',
        stepText: t('Đang kết nối AI Harness…'),
        result: null,
        error: '',
      }
    })

    setCompareTurns(prev => [...prev, {id: turnId, prompt: promptLabel, slots: initialSlots}])
    if (!presetId) setQuestion('')

    const body = JSON.stringify({
      question: trimmed,
      preset_id: presetId ?? null,
      symbol: targetSymbol,
      active_view: activeView ?? null,
      language: lang,
      history: [],
    })

    const updateTurnSlot = (slotId: string, patch: Partial<SlotRunState>) => {
      setCompareTurns(prev => prev.map(turn => (
        turn.id !== turnId
          ? turn
          : {...turn, slots: turn.slots.map(s => s.slotId === slotId ? {...s, ...patch} : s)}
      )))
    }

    try {
      await Promise.allSettled(activeSlots.map(async (slot, idx) => {
        const provSpec = meta.providers.find(p => p.id === slot.provider)
        const modelName = slot.model || provSpec?.default_model || ''
        const headers: Record<string, string> = {
          'Content-Type': 'application/json',
          'X-Copilot-Slot': `${tabIdRef.current}:${slot.id}`,
        }
        if (slot.provider !== 'deterministic' && slot.apiKey.trim() && !presetId) {
          headers['X-LLM-Api-Key'] = slot.apiKey.trim()
          headers['X-LLM-Provider'] = slot.provider
          if (modelName) headers['X-LLM-Model'] = modelName
        }
        try {
          const result = await streamSingleCall(
            body,
            headers,
            controllers[idx].signal,
            step => updateTurnSlot(slot.id, {stepText: step}),
          )
          updateTurnSlot(slot.id, {status: 'done', stepText: '', result})
        } catch (err) {
          if ((err as Error).name === 'AbortError') return
          updateTurnSlot(slot.id, {
            status: 'error',
            stepText: '',
            error: (err as Error).message || t('Không thể kết nối tới QuantVision Copilot.'),
          })
        }
      }))
    } finally {
      setBusy(false)
    }
  }

  async function runQuery(promptText: string, presetId?: string) {
    if (compareMode) {
      await runCompareQuery(promptText, presetId)
      return
    }
    if (busy) return
    const trimmed = promptText.trim()
    if (!trimmed && !presetId) return
    abortsRef.current.forEach(c => c.abort())
    const controller = new AbortController()
    abortsRef.current = [controller]
    setBusy(true)
    setErrorMsg('')
    setStepStatus(t('Đang kết nối AI Harness…'))

    const history = entries.slice(-2).flatMap(e => [
      {role: 'user' as const, content: e.prompt.slice(0, 600)},
      {role: 'assistant' as const, content: e.result.answer.slice(0, 600)},
    ])

    const headers: Record<string, string> = {
      'Content-Type': 'application/json',
      'X-Copilot-Slot': `${tabIdRef.current}:single`,
    }
    if (hasKey && !presetId) {
      headers['X-LLM-Api-Key'] = byok.apiKey.trim()
      headers['X-LLM-Provider'] = activeProvider.id
      headers['X-LLM-Model'] = effectiveModel
    }

    const body = JSON.stringify({
      question: trimmed,
      preset_id: presetId ?? null,
      symbol: targetSymbol,
      active_view: activeView ?? null,
      language: lang,
      history,
    })

    try {
      const finalResult = await streamSingleCall(body, headers, controller.signal, setStepStatus)
      const label = presetId
        ? `${targetSymbol} · ${(meta.presets.find(p => p.id === presetId)?.[lang === 'en' ? 'label_en' : 'label_vi'] ?? presetId)}`
        : trimmed
      setEntries(prev => [...prev, {id: finalResult.request_id, prompt: label, result: finalResult}])
      if (!presetId) setQuestion('')
    } catch (err) {
      if ((err as Error).name !== 'AbortError') {
        setErrorMsg((err as Error).message || t('Không thể kết nối tới QuantVision Copilot.'))
      }
    } finally {
      setBusy(false)
      setStepStatus('')
    }
  }

  function renderResultBody(res: CopilotResult, evKey: string, compact = false) {
    const evOpen = !!openEvidence[evKey]
    const hint = fallbackHintText(res.fallback_reason)
    return <>
      {res.warnings.length > 0 && (
        <div className="copilot-warnings">
          {res.warnings.map(w => (
            <span key={w} className="copilot-badge warn"><AlertTriangle size={12}/>{w}</span>
          ))}
        </div>
      )}
      {hint && <div className="copilot-fallback-hint">{hint}</div>}
      <FormattedAnswer text={res.answer}/>
      {res.chart_specs && res.chart_specs.length > 0 && (
        <div className="copilot-charts">
          {res.chart_specs.map((spec, ci) => {
            const chartTitle = lang === 'en' ? spec.title_en : spec.title_vi
            return (
              <div key={`${evKey}-chart-${ci}`} className="copilot-chart-box">
                <div className="copilot-chart-title">{chartTitle}</div>
                <Chart option={buildMiniChartOption(spec)} height={compact ? 140 : 155} label={chartTitle}/>
              </div>
            )
          })}
        </div>
      )}
      {!compact && res.follow_ups && res.follow_ups.length > 0 && (
        <div className="copilot-followups" role="group" aria-label={t('Gợi ý hỏi tiếp')}>
          {res.follow_ups.map((item, fi) => (
            <button
              key={`${evKey}-fu-${fi}`}
              type="button"
              disabled={busy}
              className="copilot-followup-chip"
              onClick={() => runQuery(lang === 'en' ? item.question_en : item.question_vi)}
            >
              <CornerDownRight size={12}/>
              <span>{lang === 'en' ? item.label_en : item.label_vi}</span>
            </button>
          ))}
        </div>
      )}
      {!compact && res.related_links && res.related_links.length > 0 && (
        <div className="copilot-links" role="group" aria-label={t('Màn hình liên quan')}>
          {res.related_links.map(link => (
            <button
              key={`${link.hash}-${link.symbol ?? ''}`}
              type="button"
              className="copilot-link-pill"
              onClick={() => {
                if (onNavigate) onNavigate(link.hash, link.symbol)
                else location.hash = link.hash
              }}
            >
              <span>{lang === 'en' ? link.label_en : link.label_vi}</span>
              <ArrowUpRight size={13}/>
            </button>
          ))}
        </div>
      )}
      <div className="copilot-meta-line">
        <span className="copilot-badge">{res.mode}</span>
        {!compact && <span className="copilot-badge">{res.versions.source}</span>}
        <span className="copilot-badge">{res.versions.provider}:{res.versions.model}</span>
        <span>{res.latency_ms} ms</span>
        {res.token_usage && (res.token_usage.total_tokens ?? 0) > 0 && (
          <span className="copilot-badge" title="Prompt / Completion tokens">
            {res.token_usage.total_tokens} tok ({res.token_usage.prompt_tokens}/{res.token_usage.completion_tokens})
          </span>
        )}
        {res.evidence.length > 0 && (
          <button
            type="button"
            className="text-link copilot-ev-toggle"
            aria-expanded={evOpen}
            onClick={() => setOpenEvidence(prev => ({...prev, [evKey]: !prev[evKey]}))}
          >
            {evOpen ? <ChevronDown size={14}/> : <ChevronRight size={14}/>}
            {t('Bằng chứng & Nguồn')} ({res.evidence.length})
          </button>
        )}
      </div>
      {evOpen && <div className="copilot-evidence-list">
        {res.evidence.map((ev, idx) => (
          <div key={`${evKey}-${idx}`} className="copilot-ev-card">
            <div className="copilot-ev-head">
              <b>{ev.title}</b>
              <small>{ev.sources.join(' · ')}</small>
            </div>
            {ev.rows.length > 0 && (
              <div className="table-wrap copilot-table-wrap">
                <table>
                  <thead>
                    <tr>{Object.keys(ev.rows[0]).map(col => <th key={col}>{col}</th>)}</tr>
                  </thead>
                  <tbody>
                    {ev.rows.slice(0, 8).map((row, rIdx) => (
                      <tr key={rIdx}>
                        {Object.keys(ev.rows[0]).map(col => <td key={col}>{formatCell(row[col])}</td>)}
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </div>
        ))}
        {res.citations.length > 0 && (
          <div className="copilot-citations">
            {res.citations.map(c => (
              <span key={c.source} className="copilot-cite">
                {c.source}{c.release_id ? ` · ${c.release_id}` : ''}{c.publish_health ? ` (${c.publish_health})` : ''}
              </span>
            ))}
          </div>
        )}
      </div>}
    </>
  }

  const keyCheckSingle = slotStatus['slot-1'] ?? {state: 'idle', text: ''}
  const hasHistory = compareMode ? compareTurns.length > 0 : entries.length > 0

  return <div className={`copilot-shell${compareMode ? ' compare-mode' : ''}`}>
    <div className="copilot-bar">
      <div className="copilot-status-pill">
        <ShieldCheck size={15}/>
        <span>
          {compareMode
            ? `${t('So sánh song song')} · ${activeSlots.length} ${t('Cửa sổ').toLowerCase()}`
            : hasKey
              ? `BYOK · ${activeProvider.id} (${effectiveModel})`
              : meta.server_key_configured
                ? t('Chế độ Local API (.env)')
                : t('Chế độ tra cứu trực tiếp (Không cần API key)')}
        </span>
      </div>
      <div className="copilot-bar-actions">
        <div className="copilot-mode-switch" role="group" aria-label={t('So sánh song song')}>
          <button
            type="button"
            className={`copilot-mode-btn${!compareMode ? ' active' : ''}`}
            aria-pressed={!compareMode}
            onClick={() => setCompareMode(false)}
          >
            <Square size={12}/>{t('1 cửa sổ')}
          </button>
          <button
            type="button"
            className={`copilot-mode-btn${compareMode ? ' active' : ''}`}
            aria-pressed={compareMode}
            onClick={() => {
              setCompareMode(true)
              if (!slots.some((s, idx) => idx > 0 && s.apiKey.trim().length > 0)) setShowByok(true)
            }}
          >
            <Columns2 size={13}/>{t('So sánh 2–3 cửa sổ')}
          </button>
        </div>
        <select aria-label={t('Mã ngữ cảnh')} value={targetSymbol} onChange={e => setTargetSymbol(e.target.value)}>
          {symbols.map(s => <option key={s} value={s}>{s}</option>)}
        </select>
        <button type="button" className="btn copilot-byok-btn" aria-expanded={showByok} onClick={() => setShowByok(v => !v)}>
          <KeyRound size={14}/>{t('Cài đặt API (BYOK)')}
        </button>
        {hasHistory && (
          <button
            type="button"
            className="icon-btn"
            aria-label={t('Làm mới hội thoại')}
            onClick={() => {
              abortsRef.current.forEach(c => c.abort())
              if (compareMode) setCompareTurns([])
              else setEntries([])
            }}
          >
            <RotateCcw size={15}/>
          </button>
        )}
      </div>
    </div>

    {showByok && !compareMode && <div className="copilot-byok-panel">
      <div className="copilot-byok-grid">
        <label>
          <span>{t('Nhà cung cấp API')}</span>
          <select aria-label={t('Nhà cung cấp API')} value={activeProvider.id} onChange={e => {
            const p = meta.providers.find(item => item.id === e.target.value)
            updateByok({provider: e.target.value, model: p?.default_model ?? ''})
          }}>
            {meta.providers.map(p => <option key={p.id} value={p.id}>{p.label}</option>)}
          </select>
        </label>
        <label>
          <span>Model</span>
          <div className="copilot-model-row">
            <input
              type="text"
              aria-label="Model"
              list="copilot-model-list"
              placeholder={activeProvider.default_model}
              value={byok.model}
              onChange={e => updateByok({model: e.target.value})}
            />
            <button
              type="button"
              className="btn copilot-btn-sm"
              disabled={!hasKey || keyCheckSingle.state === 'testing'}
              onClick={() => fetchSlotModels('slot-1', activeProvider.id, byok.apiKey)}
            >
              <RefreshCw size={12}/>{t('Tải model')}
            </button>
          </div>
          <datalist id="copilot-model-list">
            {modelsForProvider(activeProvider.id).map(m => <option key={m} value={m}/>)}
          </datalist>
        </label>
        <label className="copilot-key-field">
          <span>API Key (BYOK)</span>
          <div className="copilot-key-row">
            <input
              type="password"
              autoComplete="off"
              spellCheck={false}
              placeholder={t('Dán API key cá nhân (tùy chọn)…')}
              value={byok.apiKey}
              onChange={e => updateByok({apiKey: e.target.value})}
            />
            <button
              type="button"
              className="btn"
              disabled={keyCheckSingle.state === 'testing' || (!hasKey && !meta.server_key_configured)}
              onClick={() => testSlotKey('slot-1', activeProvider.id, effectiveModel, byok.apiKey)}
            >
              <CheckCircle2 size={14}/>{t('Kiểm tra key')}
            </button>
            {hasKey && (
              <button type="button" className="btn" aria-label={t('Xóa key')} onClick={() => updateByok({apiKey: ''})}>
                <Trash2 size={14}/>{t('Xóa key')}
              </button>
            )}
          </div>
          {keyCheckSingle.state !== 'idle' && (
            <div role="status" className={`copilot-key-status ${keyCheckSingle.state}`}>{keyCheckSingle.text}</div>
          )}
        </label>
      </div>
      <small>{t('Khóa chỉ lưu tạm trong tab này (sessionStorage) và gửi qua HTTPS header; không lưu vào DB hay log. Để trống vẫn dùng được đầy đủ câu hỏi mẫu.')}</small>
    </div>}

    {showByok && compareMode && <div className="copilot-byok-panel">
      <div className="copilot-slots-head">
        <b>{t('Cấu hình 2–3 key/model song song (BYOK)')}</b>
        <button
          type="button"
          className="btn copilot-btn-sm"
          onClick={() => updateSlot('slot-3', {enabled: !slots[2]?.enabled})}
        >
          {slots[2]?.enabled ? <><X size={12}/>{t('Ẩn cửa sổ thứ 3')}</> : <><Plus size={12}/>{t('Thêm cửa sổ thứ 3')}</>}
        </button>
      </div>
      <div className={`copilot-slots-grid${activeSlots.length === 3 ? ' cols-3' : ''}`}>
        {activeSlots.map((slot, idx) => {
          const prov = meta.providers.find(p => p.id === slot.provider)
          const st = slotStatus[slot.id] ?? {state: 'idle', text: ''}
          const slotHasKey = slot.apiKey.trim().length > 0 && slot.provider !== 'deterministic'
          const listId = `copilot-models-${slot.id}`
          return <div key={slot.id} className="copilot-slot-card">
            <div className="copilot-slot-title">
              <span>
                <i className={`copilot-slot-dot${slotHasKey ? ' ready' : ''}`}/>
                {t('Cửa sổ')} {idx + 1}
              </span>
              <span className="copilot-badge">
                {slotHasKey ? slot.provider : t('Không cần key (Rule-Engine)')}
              </span>
            </div>
            <label>
              <span>{t('Nhà cung cấp API')}</span>
              <select
                aria-label={`${t('Cửa sổ')} ${idx + 1} · ${t('Nhà cung cấp API')}`}
                value={slot.provider}
                onChange={e => {
                  const p = meta.providers.find(item => item.id === e.target.value)
                  updateSlot(slot.id, {provider: e.target.value, model: p?.default_model ?? ''})
                }}
              >
                {meta.providers.map(p => <option key={p.id} value={p.id}>{p.label}</option>)}
                <option value="deterministic">{t('Không cần key (Rule-Engine)')}</option>
              </select>
            </label>
            {slot.provider !== 'deterministic' && <>
              <label>
                <span>Model</span>
                <div className="copilot-model-row">
                  <input
                    type="text"
                    aria-label={`${t('Cửa sổ')} ${idx + 1} · Model`}
                    list={listId}
                    placeholder={prov?.default_model ?? ''}
                    value={slot.model}
                    onChange={e => updateSlot(slot.id, {model: e.target.value})}
                  />
                  <button
                    type="button"
                    className="btn copilot-btn-sm"
                    disabled={!slotHasKey || st.state === 'testing'}
                    onClick={() => fetchSlotModels(slot.id, slot.provider, slot.apiKey)}
                  >
                    <RefreshCw size={12}/>{t('Tải model')}
                  </button>
                </div>
                <datalist id={listId}>
                  {modelsForProvider(slot.provider).map(m => <option key={m} value={m}/>)}
                </datalist>
              </label>
              <label>
                <span>API Key (BYOK)</span>
                <div className="copilot-key-row">
                  <input
                    type="password"
                    autoComplete="off"
                    spellCheck={false}
                    aria-label={`${t('Cửa sổ')} ${idx + 1} · API Key`}
                    placeholder={t('Dán API key cá nhân (tùy chọn)…')}
                    value={slot.apiKey}
                    onChange={e => updateSlot(slot.id, {apiKey: e.target.value})}
                  />
                  <button
                    type="button"
                    className="btn copilot-btn-sm"
                    disabled={!slotHasKey || st.state === 'testing'}
                    onClick={() => testSlotKey(slot.id, slot.provider, slot.model || prov?.default_model || '', slot.apiKey)}
                  >
                    <CheckCircle2 size={12}/>{t('Kiểm tra key')}
                  </button>
                  {slotHasKey && (
                    <button type="button" className="btn copilot-btn-sm" aria-label={t('Xóa key')} onClick={() => updateSlot(slot.id, {apiKey: ''})}>
                      <Trash2 size={12}/>
                    </button>
                  )}
                </div>
                {st.state !== 'idle' && <div role="status" className={`copilot-key-status ${st.state}`}>{st.text}</div>}
              </label>
            </>}
          </div>
        })}
      </div>
      <small>{t('Khóa chỉ lưu tạm trong tab này (sessionStorage) và gửi qua HTTPS header; không lưu vào DB hay log. Để trống vẫn dùng được đầy đủ câu hỏi mẫu.')}</small>
    </div>}

    <div className="copilot-presets" role="group" aria-label={t('Câu hỏi gợi ý nhanh')}>
      {meta.presets.map(preset => (
        <button
          key={preset.id}
          type="button"
          disabled={busy || !meta.enabled}
          className="copilot-chip"
          onClick={() => runQuery('', preset.id)}
        >
          <Sparkles size={13}/>
          <span>{lang === 'en' ? preset.label_en : preset.label_vi}</span>
        </button>
      ))}
    </div>

    <div className="copilot-feed" aria-live="polite">
      {!hasHistory && !busy && (
        <div className="copilot-empty">
          <p>{t('Chọn một gợi ý nhanh bên trên hoặc đặt câu hỏi về điểm Screener, dòng tiền 1H, DeFi, Options Deribit hay độ mới dữ liệu Serving.')}</p>
          <small>{t('Mọi số liệu được đọc chỉ đọc từ PostgreSQL Serving / Preview và đính kèm mã release, không tự bịa số.')}</small>
        </div>
      )}

      {!compareMode && entries.map(entry => (
        <article key={entry.id} className="copilot-turn">
          <div className="copilot-q">{entry.prompt}</div>
          <div className="copilot-a">{renderResultBody(entry.result, entry.id, false)}</div>
        </article>
      ))}

      {compareMode && compareTurns.map(turn => {
        const firstFollowUps = turn.slots.find(s => s.result?.follow_ups?.length)?.result?.follow_ups ?? []
        return <section key={turn.id} className="copilot-compare-turn">
          <div className="copilot-q">{turn.prompt}</div>
          <div className={`copilot-compare-grid${turn.slots.length === 3 ? ' cols-3' : ''}`}>
            {turn.slots.map(slotRun => (
              <article key={`${turn.id}-${slotRun.slotId}`} className="copilot-window">
                <div className="copilot-window-head">
                  <b>{slotRun.title}</b>
                  {slotRun.status === 'running' && <span className="copilot-badge">{t('Đang xử lý…')}</span>}
                  {slotRun.result && <span className="copilot-badge">{slotRun.result.latency_ms} ms</span>}
                </div>
                {slotRun.status === 'running' && (
                  <div className="copilot-busy" role="status">{slotRun.stepText || t('Đang xử lý…')}</div>
                )}
                {slotRun.error && <p className="warning" role="alert">{slotRun.error}</p>}
                {slotRun.result && renderResultBody(slotRun.result, `${turn.id}-${slotRun.slotId}`, true)}
              </article>
            ))}
          </div>
          {firstFollowUps.length > 0 && (
            <div className="copilot-followups" role="group" aria-label={t('Gợi ý hỏi tiếp')}>
              {firstFollowUps.map((item, fi) => (
                <button
                  key={`${turn.id}-fu-${fi}`}
                  type="button"
                  disabled={busy}
                  className="copilot-followup-chip"
                  onClick={() => runQuery(lang === 'en' ? item.question_en : item.question_vi)}
                >
                  <CornerDownRight size={12}/>
                  <span>{lang === 'en' ? item.label_en : item.label_vi}</span>
                </button>
              ))}
            </div>
          )}
        </section>
      })}

      {!compareMode && busy && <div className="copilot-busy" role="status">{stepStatus || t('Đang xử lý…')}</div>}
      {errorMsg && <p className="warning" role="alert">{errorMsg}</p>}
    </div>

    <form className="copilot-form" onSubmit={e => {e.preventDefault(); runQuery(question)}}>
      <input
        type="text"
        aria-label={t('Hỏi QuantVision Copilot')}
        placeholder={t('Ví dụ: Tại sao BTC bị PARTIAL? So sánh dòng tiền BTC và ETH 24h…')}
        value={question}
        maxLength={1200}
        disabled={busy || !meta.enabled}
        onChange={e => setQuestion(e.target.value)}
      />
      <button type="submit" className="btn copilot-send" disabled={busy || !meta.enabled || !question.trim()}>
        <Send size={15}/>{compareMode ? `${t('Gửi song song')} (${activeSlots.length})` : t('Gửi')}
      </button>
    </form>
  </div>
}
