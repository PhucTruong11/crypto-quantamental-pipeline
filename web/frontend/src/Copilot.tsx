import { useEffect, useRef, useState, type ReactNode } from 'react'
import { AlertTriangle, ArrowUpRight, CheckCircle2, ChevronDown, ChevronRight, CornerDownRight, KeyRound, RotateCcw, Send, ShieldCheck, Sparkles, Trash2 } from 'lucide-react'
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

export const BYOK_STORAGE_KEY = 'quantvision.copilot.byok'

const DEFAULT_PROVIDERS: CopilotProvider[] = [
  {id: 'gemini', label: 'Google AI Studio (Gemini API)', default_model: 'gemini-2.5-flash-lite',
    models: ['gemini-2.5-flash-lite', 'gemini-2.5-flash', 'gemini-2.5-pro', 'gemma-4-31b-it', 'gemma-4-26b-a4b-it', 'gemini-2.0-flash']},
  {id: 'groq', label: 'Groq Cloud (OpenAI-compatible)', default_model: 'openai/gpt-oss-20b',
    models: ['openai/gpt-oss-20b', 'openai/gpt-oss-120b', 'llama-3.1-8b-instant', 'llama-3.3-70b-versatile', 'qwen/qwen3.8-27b', 'moonshotai/kimi-k2-instruct-0905']},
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
]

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
  return {provider: 'gemini', model: 'gemini-2.5-flash-lite', apiKey: ''}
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
  const re = /(\*\*[^*]+\*\*|`[^`]+`)/g
  let last = 0
  let idx = 0
  for (const m of text.matchAll(re)) {
    const pos = m.index ?? 0
    if (pos > last) parts.push(text.slice(last, pos))
    const tok = m[0]
    if (tok.startsWith('**')) parts.push(<strong key={idx++}>{tok.slice(2, -2)}</strong>)
    else parts.push(<code key={idx++}>{tok.slice(1, -1)}</code>)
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

    // Markdown table block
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

    // Bullet or numbered list block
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

    // Heading or plain paragraph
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

export function Copilot({symbol, symbols, onNavigate}: {
  symbol: string
  symbols: string[]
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
  const [byok, setByok] = useState<ByokConfig>(() => loadByokConfig())
  const [showByok, setShowByok] = useState(false)
  const [keyCheck, setKeyCheck] = useState<{state: 'idle' | 'testing' | 'ok' | 'err'; text: string}>({state: 'idle', text: ''})
  const [targetSymbol, setTargetSymbol] = useState(symbol)
  const [question, setQuestion] = useState('')
  const [busy, setBusy] = useState(false)
  const [stepStatus, setStepStatus] = useState('')
  const [errorMsg, setErrorMsg] = useState('')
  const [entries, setEntries] = useState<Entry[]>([])
  const [openEvidence, setOpenEvidence] = useState<Record<string, boolean>>({})
  const abortRef = useRef<AbortController | null>(null)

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
      abortRef.current?.abort()
    }
  }, [])

  const activeProvider = meta.providers.find(p => p.id === byok.provider) ?? meta.providers[0] ?? DEFAULT_PROVIDERS[0]
  const effectiveModel = byok.model || activeProvider.default_model
  const hasKey = byok.apiKey.trim().length > 0

  function updateByok(patch: Partial<ByokConfig>) {
    const next = {...byok, ...patch}
    setByok(next)
    saveByokConfig(next)
    setKeyCheck({state: 'idle', text: ''})
  }

  function clearKey() {
    const next = {...byok, apiKey: ''}
    setByok(next)
    saveByokConfig(next)
    setKeyCheck({state: 'idle', text: ''})
  }

  async function testKeyConnection() {
    if (!hasKey && !meta.server_key_configured) return
    setKeyCheck({state: 'testing', text: t('Đang kiểm tra kết nối API…')})
    const headers: Record<string, string> = {
      'X-LLM-Provider': activeProvider.id,
      'X-LLM-Model': effectiveModel,
    }
    if (hasKey) headers['X-LLM-Api-Key'] = byok.apiKey.trim()
    try {
      const resp = await fetch('/api/copilot/test-key', {method: 'POST', headers})
      const data = await resp.json().catch(() => ({ok: false, code: `http_${resp.status}`, message: `HTTP ${resp.status}`}))
      if (resp.ok && data.ok) {
        setKeyCheck({
          state: 'ok',
          text: `${t('Kết nối thành công')} · ${data.provider}:${data.model} (${data.latency_ms} ms)`,
        })
      } else {
        const codeLabel = data.code === 'auth_error'
          ? t('Sai API key hoặc không đủ quyền (401/403)')
          : data.code === 'rate_limited'
            ? t('API key đang hết hạn mức (429)')
            : (data.message || data.detail || `HTTP ${resp.status}`)
        setKeyCheck({state: 'err', text: String(codeLabel)})
      }
    } catch {
      setKeyCheck({state: 'err', text: t('Không thể kết nối tới máy chủ kiểm tra key.')})
    }
  }

  async function runQuery(promptText: string, presetId?: string) {
    if (busy) return
    const trimmed = promptText.trim()
    if (!trimmed && !presetId) return
    abortRef.current?.abort()
    const controller = new AbortController()
    abortRef.current = controller
    setBusy(true)
    setErrorMsg('')
    setStepStatus(t('Đang kết nối AI Harness…'))

    const history = entries.slice(-2).flatMap(e => [
      {role: 'user' as const, content: e.prompt.slice(0, 600)},
      {role: 'assistant' as const, content: e.result.answer.slice(0, 600)},
    ])

    const headers: Record<string, string> = {'Content-Type': 'application/json'}
    if (hasKey && !presetId) {
      headers['X-LLM-Api-Key'] = byok.apiKey.trim()
      headers['X-LLM-Provider'] = activeProvider.id
      headers['X-LLM-Model'] = effectiveModel
    }

    const body = JSON.stringify({
      question: trimmed,
      preset_id: presetId ?? null,
      symbol: targetSymbol,
      language: lang,
      history,
    })

    try {
      const resp = await fetch('/api/copilot/stream', {method: 'POST', headers, body, signal: controller.signal})
      if (!resp.ok || !resp.body) {
        const err = await resp.json().catch(() => ({detail: `HTTP ${resp.status}`}))
        setErrorMsg(typeof err.detail === 'string' ? err.detail : `HTTP ${resp.status}`)
        return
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
            setStepStatus(evt.content)
          } else if (evt.type === 'result' && evt.data && typeof evt.data === 'object') {
            finalResult = evt.data as CopilotResult
          } else if (evt.type === 'error' && typeof evt.content === 'string') {
            setErrorMsg(evt.content)
          }
        }
      }
      if (finalResult) {
        const label = presetId
          ? `${targetSymbol} · ${(meta.presets.find(p => p.id === presetId)?.[lang === 'en' ? 'label_en' : 'label_vi'] ?? presetId)}`
          : trimmed
        setEntries(prev => [...prev, {id: finalResult!.request_id, prompt: label, result: finalResult!}])
        if (!presetId) setQuestion('')
      }
    } catch (err) {
      if ((err as Error).name !== 'AbortError') {
        setErrorMsg(t('Không thể kết nối tới QuantVision Copilot.'))
      }
    } finally {
      setBusy(false)
      setStepStatus('')
    }
  }

  return <div className="copilot-shell">
    <div className="copilot-bar">
      <div className="copilot-status-pill">
        <ShieldCheck size={15}/>
        <span>
          {hasKey
            ? `BYOK · ${activeProvider.id} (${effectiveModel})`
            : meta.server_key_configured
              ? t('Chế độ Local API (.env)')
              : t('Chế độ tra cứu trực tiếp (Không cần API key)')}
        </span>
      </div>
      <div className="copilot-bar-actions">
        <select aria-label={t('Mã ngữ cảnh')} value={targetSymbol} onChange={e => setTargetSymbol(e.target.value)}>
          {symbols.map(s => <option key={s} value={s}>{s}</option>)}
        </select>
        <button type="button" className="btn copilot-byok-btn" aria-expanded={showByok} onClick={() => setShowByok(v => !v)}>
          <KeyRound size={14}/>{t('Cài đặt API (BYOK)')}
        </button>
        {entries.length > 0 && (
          <button type="button" className="icon-btn" aria-label={t('Làm mới hội thoại')} onClick={() => setEntries([])}>
            <RotateCcw size={15}/>
          </button>
        )}
      </div>
    </div>

    {showByok && <div className="copilot-byok-panel">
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
          <input
            type="text"
            aria-label="Model"
            list="copilot-model-list"
            placeholder={activeProvider.default_model}
            value={byok.model}
            onChange={e => updateByok({model: e.target.value})}
          />
          <datalist id="copilot-model-list">
            {activeProvider.models.map(m => <option key={m} value={m}/>)}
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
              disabled={keyCheck.state === 'testing' || (!hasKey && !meta.server_key_configured)}
              onClick={testKeyConnection}
            >
              <CheckCircle2 size={14}/>{t('Kiểm tra key')}
            </button>
            {hasKey && (
              <button type="button" className="btn" aria-label={t('Xóa key')} onClick={clearKey}>
                <Trash2 size={14}/>{t('Xóa key')}
              </button>
            )}
          </div>
          {keyCheck.state !== 'idle' && (
            <div role="status" className={`copilot-key-status ${keyCheck.state}`}>{keyCheck.text}</div>
          )}
        </label>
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
      {entries.length === 0 && !busy && (
        <div className="copilot-empty">
          <p>{t('Chọn một gợi ý nhanh bên trên hoặc đặt câu hỏi về điểm Screener, dòng tiền 1H, DeFi, Options Deribit hay độ mới dữ liệu Serving.')}</p>
          <small>{t('Mọi số liệu được đọc chỉ đọc từ PostgreSQL Serving / Preview và đính kèm mã release, không tự bịa số.')}</small>
        </div>
      )}

      {entries.map(entry => {
        const res = entry.result
        const evOpen = !!openEvidence[entry.id]
        return <article key={entry.id} className="copilot-turn">
          <div className="copilot-q">{entry.prompt}</div>
          <div className="copilot-a">
            {res.warnings.length > 0 && (
              <div className="copilot-warnings">
                {res.warnings.map(w => (
                  <span key={w} className="copilot-badge warn"><AlertTriangle size={12}/>{w}</span>
                ))}
              </div>
            )}
            <FormattedAnswer text={res.answer}/>
            {res.chart_specs && res.chart_specs.length > 0 && (
              <div className="copilot-charts">
                {res.chart_specs.map((spec, ci) => {
                  const chartTitle = lang === 'en' ? spec.title_en : spec.title_vi
                  return (
                    <div key={`${entry.id}-chart-${ci}`} className="copilot-chart-box">
                      <div className="copilot-chart-title">{chartTitle}</div>
                      <Chart option={buildMiniChartOption(spec)} height={155} label={chartTitle}/>
                    </div>
                  )
                })}
              </div>
            )}
            {res.follow_ups && res.follow_ups.length > 0 && (
              <div className="copilot-followups" role="group" aria-label={t('Gợi ý hỏi tiếp')}>
                {res.follow_ups.map((item, fi) => (
                  <button
                    key={`${entry.id}-fu-${fi}`}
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
            {res.related_links && res.related_links.length > 0 && (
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
              <span className="copilot-badge">{res.versions.source}</span>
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
                  onClick={() => setOpenEvidence(prev => ({...prev, [entry.id]: !prev[entry.id]}))}
                >
                  {evOpen ? <ChevronDown size={14}/> : <ChevronRight size={14}/>}
                  {t('Bằng chứng & Nguồn')} ({res.evidence.length})
                </button>
              )}
            </div>
            {evOpen && <div className="copilot-evidence-list">
              {res.evidence.map((ev, idx) => (
                <div key={`${entry.id}-${idx}`} className="copilot-ev-card">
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
          </div>
        </article>
      })}

      {busy && <div className="copilot-busy" role="status">{stepStatus || t('Đang xử lý…')}</div>}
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
        <Send size={15}/>{t('Gửi')}
      </button>
    </form>
  </div>
}
