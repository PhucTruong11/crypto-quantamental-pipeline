import { QueryClient } from '@tanstack/react-query'
import { afterEach, expect, it, vi } from 'vitest'
import { fetchSnapshot, freshnessWarnings } from './snapshot'

it('checks release age even on a cached response and distinguishes missing scopes',()=>{
  const day='2026-12-29T00:00:00Z'
  const releases={hourly:day,daily:day,history:day}
  const now=Date.parse(day)
  expect(freshnessWarnings(releases,now+3*3600000)).toEqual([])
  expect(freshnessWarnings(releases,now+4*3600000)).toEqual(['hourly'])
  expect(freshnessWarnings(releases,now+55*3600000)).toEqual(['hourly','daily','history'])
  expect(freshnessWarnings({daily:day},now)).toEqual(['hourly'])
  expect(freshnessWarnings({hourly:'invalid',daily:day},now)).toEqual(['hourly'])
  expect(freshnessWarnings(releases,now-3600000)).toHaveLength(3)
})

afterEach(()=>vi.unstubAllGlobals())

it('reuses the in-memory snapshot on 304 and accepts a replacement for the same day', async()=>{
  const client = new QueryClient()
  const read = ()=>client.fetchQuery({queryKey:['snapshot'],queryFn:fetchSnapshot})
  const reply = (value:number)=>Response.json({release:'2026-12-29',value},{headers:{ETag:'"'+value+'"'}})
  const request = vi.fn().mockResolvedValueOnce(reply(1))
    .mockResolvedValueOnce(new Response(null,{status:304})).mockResolvedValueOnce(reply(2))
  vi.stubGlobal('fetch',request)
  const initial = await read()
  expect(await read()).toBe(initial)
  expect(request.mock.calls[0][1].headers).toBeUndefined()
  expect(request.mock.calls[1][1].headers['If-None-Match']).toBe('"1"')
  expect((await read()).etag).toBe('"2"')
  client.clear()
})
