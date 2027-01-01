import type { QueryFunctionContext } from '@tanstack/react-query'
import type { Snapshot } from './types'

type Result = { snapshot: Snapshot, etag: string | null }

export function freshnessWarnings(cutoffs:Record<string,string>, now:number) {
  const limits = {hourly:3, daily:30, history:54}
  return Object.entries(limits).filter(([scope,hours])=>{
    if (scope==='history' && !(scope in cutoffs)) return false
    const age = now - Date.parse(cutoffs[scope])
    return !Number.isFinite(age) || age < -900000 || age > hours*3600000
  }).map(([scope])=>scope)
}

export async function fetchSnapshot({client,queryKey,signal}:QueryFunctionContext):Promise<Result> {
  const previous = client.getQueryData<Result>(queryKey)
  const headers = previous?.etag ? {'If-None-Match':previous.etag} : undefined
  const view = queryKey[1]
  const url = view && view!=='full' ? '/api/dashboard?view='+encodeURIComponent(String(view)) : '/api/dashboard'
  const response = await fetch(url,{signal,headers})
  if (response.status === 304 && previous?.etag) return previous
  if (!response.ok) throw new Error((await response.json()).detail)
  return {snapshot:await response.json(),etag:response.headers.get('etag')}
}
