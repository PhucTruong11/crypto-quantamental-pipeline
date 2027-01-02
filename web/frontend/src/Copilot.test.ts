import { describe, expect, it } from 'vitest'
import { BYOK_STORAGE_KEY, buildMiniChartOption, loadByokConfig, parseSseEvents, saveByokConfig } from './Copilot'

function memoryStorage() {
  const store = new Map<string, string>()
  return {
    getItem: (k: string) => store.get(k) ?? null,
    setItem: (k: string, v: string) => { store.set(k, v) },
    removeItem: (k: string) => { store.delete(k) },
  }
}

describe('Copilot BYOK storage & SSE helpers', () => {
  it('stores BYOK credentials only when non-empty and clears on empty key', () => {
    const s = memoryStorage()
    expect(loadByokConfig(s)).toEqual({provider: 'gemini', model: 'gemini-3.5-flash-lite', apiKey: ''})
    const demoKey = 'demo-' + 'provider-key-123'
    saveByokConfig({provider: 'groq', model: 'llama-3.3-70b-versatile', apiKey: demoKey}, s)
    expect(loadByokConfig(s)).toEqual({provider: 'groq', model: 'llama-3.3-70b-versatile', apiKey: demoKey})
    saveByokConfig({provider: 'groq', model: 'llama-3.3-70b-versatile', apiKey: '   '}, s)
    expect(s.getItem(BYOK_STORAGE_KEY)).toBeNull()
  })

  it('parses multi-frame SSE chunks and preserves partial trailing frames', () => {
    const chunk =
      'data: {"type":"status","content":"Step 1"}\n\n' +
      'data: {"type":"result","data":{"mode":"deterministic"}}\n\n' +
      'data: {"type":"partial'
    const {events, remainder} = parseSseEvents(chunk)
    expect(events).toHaveLength(2)
    expect(events[0]).toEqual({type: 'status', content: 'Step 1'})
    expect(events[1]).toEqual({type: 'result', data: {mode: 'deterministic'}})
    expect(remainder).toBe('data: {"type":"partial')
  })

  it('builds typed ECharts mini-chart options distinguishing positive and negative values', () => {
    const opt = buildMiniChartOption({
      kind: 'bar',
      title_vi: 'Dòng tiền',
      title_en: 'Flow',
      unit: 'USD',
      categories: ['BTC', 'ETH'],
      values: [-200, 150],
    })
    const series = (opt.series as {data: {value: number; itemStyle: {color: string}}[]}[])[0]
    expect(series.data[0].itemStyle.color).toBe('#e07a5f')
    expect(series.data[1].itemStyle.color).toBe('#4ecdc4')
  })
})
