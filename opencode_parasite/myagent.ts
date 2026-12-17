#!/usr/bin/env node
// ═══════════════════════════════════════════════════════════════════════════
//  myagent — full functional proxy of packages/tui/src/app.tsx
//  Every command, every effect, every HITL path. No SolidJS. No renderer.
// ═══════════════════════════════════════════════════════════════════════════

import { existsSync, readFileSync } from "node:fs"
import { homedir } from "node:os"
import { join } from "node:path"
import * as readline from "node:readline"

// ───────────────────────────────────────────────────────────────────────────
//  1. CONFIG
// ───────────────────────────────────────────────────────────────────────────
const CWD = process.cwd()
const PORT = process.env.OPENCODE_PORT ?? "4096"
const BASE = process.env.OPENCODE_BASE_URL ?? `http://127.0.0.1:${PORT}`
const DEFAULT_MODEL = process.env.OPENCODE_MODEL ?? "opencode/tinsel-alpha-free"
const AUTO_APPROVE = process.env.AUTO_APPROVE === "1"
const DEBUG = process.env.DEBUG === "1"
const TRACE = process.env.MYAGENT_TRACE === "1"
const MAX_SUBAGENT_DEPTH = Number(process.env.MAX_SUBAGENT_DEPTH ?? 3)

function resolvePassword(): string {
  if (process.env.OPENCODE_SERVER_PASSWORD) return process.env.OPENCODE_SERVER_PASSWORD
  const paths = [
    join(homedir(), ".local/share/opencode/service.json"),
    join(homedir(), ".config/opencode/service.json"),
    join(CWD, ".opencode", "service.json"),
  ]
  for (const p of paths) {
    if (!existsSync(p)) continue
    try {
      const d = JSON.parse(readFileSync(p, "utf8"))
      if (d?.password) return d.password
    } catch { /* ignore */ }
  }
  throw new Error("OPENCODE_SERVER_PASSWORD not set and no service.json found")
}

const PW = resolvePassword()
const AUTH = "Basic " + Buffer.from(`opencode:${PW}`).toString("base64")

// ───────────────────────────────────────────────────────────────────────────
//  2. HTTP CLIENT
// ───────────────────────────────────────────────────────────────────────────
async function api<T = any>(method: string, path: string, body?: any): Promise<T> {
  const res = await fetch(BASE + path, {
    method,
    headers: { "Content-Type": "application/json", Authorization: AUTH },
    body: body ? JSON.stringify(body) : undefined,
  })
  const text = await res.text()
  if (!res.ok) throw new Error(`${method} ${path} → ${res.status}: ${text.slice(0, 400)}`)
  if (!text) return null as T
  try {
    const parsed = JSON.parse(text)
    return (parsed && typeof parsed === "object" && "data" in parsed ? parsed.data : parsed) as T
  } catch {
    return text as unknown as T
  }
}

async function apiAny<T = any>(
  candidates: Array<{ method: string; path: string; body?: any }>,
): Promise<T> {
  let lastErr: Error | null = null
  for (const c of candidates) {
    try { return await api<T>(c.method, c.path, c.body) }
    catch (e) { lastErr = e as Error }
  }
  throw lastErr ?? new Error("all candidates failed")
}

// ───────────────────────────────────────────────────────────────────────────
//  3. NOTIFICATION BUS
// ───────────────────────────────────────────────────────────────────────────
type Handler = (ev: any) => void | Promise<void>

class NotificationBus {
  private topics = new Map<string, Set<Handler>>()
  private wildcard = new Set<Handler>()

  on(topic: string, fn: Handler): () => void {
    if (!this.topics.has(topic)) this.topics.set(topic, new Set())
    this.topics.get(topic)!.add(fn)
    return () => this.topics.get(topic)?.delete(fn)
  }

  onAll(fn: Handler): () => void {
    this.wildcard.add(fn)
    return () => this.wildcard.delete(fn)
  }

  async publish(ev: any): Promise<void> {
    const type = String(ev?.type ?? "unknown")
    const handlers = [
      ...(this.topics.get(type) ?? []),
      ...(this.topics.get("*") ?? []),
      ...this.wildcard,
    ]
    await Promise.allSettled(
      handlers.map((h) => {
        try { return Promise.resolve(h(ev)) }
        catch (e) { debug(`handler threw on ${type}: ${(e as Error).message}`) }
      }),
    )
  }
}

const bus = new NotificationBus()

// ───────────────────────────────────────────────────────────────────────────
//  4. STATE
// ───────────────────────────────────────────────────────────────────────────
type Conn = "connected" | "reconnecting" | "disconnected"

interface PendingPermission { id: string; sessionID: string; permission: string; patterns: string[]; metadata: any }
interface PendingForm { id: string; sessionID: string; title: string; fields: any[] }

const state = {
  directory: CWD,
  connection: "disconnected" as Conn,
  sessionID: null as string | null,
  sessions: [] as any[],
  models: [] as any[],
  agents: [] as any[],
  mcps: [] as any[],
  providers: [] as any[],
  config: null as any,
  info: null as any,
  currentModel: null as { providerID: string; modelID: string } | null,
  currentAgent: null as string | null,
  recentModels: [] as string[],
  favorites: new Set<string>(),
  pendingPermissions: new Map<string, PendingPermission>(),
  pendingForms: new Map<string, PendingForm>(),
  exited: false,
}

// ───────────────────────────────────────────────────────────────────────────
//  5. OUTPUT
// ───────────────────────────────────────────────────────────────────────────
const out = (s: string) => process.stdout.write(s)
const line = (s = "") => process.stdout.write(s + "\n")
const errLine = (s: string) => process.stderr.write(s + "\n")

function debug(...a: any[]) {
  if (DEBUG) errLine(`[debug] ${a.map((x) => (typeof x === "object" ? JSON.stringify(x) : x)).join(" ")}`)
}

function toast(o: { title?: string; message: string; variant?: string }) {
  const p = o.variant === "error" ? "✗ " : o.variant === "warning" ? "⚠ " : o.variant === "success" ? "✓ " : "ℹ "
  errLine(`\n${p}${o.title ? o.title + ": " : ""}${o.message}`)
}

// ───────────────────────────────────────────────────────────────────────────
//  6. READLINE
// ───────────────────────────────────────────────────────────────────────────
let rl: readline.Interface | null = null
const getRl = () => (rl ??= readline.createInterface({ input: process.stdin, output: process.stdout }))
const readLine = (p: string) => new Promise<string>((r) => getRl().question(p, (a) => r(a)))
const canPrompt = () => process.stdin.isTTY === true

// ───────────────────────────────────────────────────────────────────────────
//  7. SSE STREAM
// ───────────────────────────────────────────────────────────────────────────
let streamAbort = false
let mcpTimer: ReturnType<typeof setInterval> | null = null

async function* rawStream(): AsyncGenerator<any> {
  const url = `${BASE}/api/event?directory=${encodeURIComponent(state.directory)}`
  const res = await fetch(url, { headers: { Authorization: AUTH, Accept: "text/event-stream" } })
  if (!res.ok || !res.body) throw new Error(`SSE ${res.status}`)

  const reader = res.body.getReader()
  const dec = new TextDecoder()
  let buf = ""

  while (true) {
    const { value, done } = await reader.read()
    if (done) return
    buf += dec.decode(value, { stream: true })
    const blocks = buf.split("\n\n")
    buf = blocks.pop() ?? ""
    for (const block of blocks) {
      const data = block.split("\n").filter((l) => l.startsWith("data:")).map((l) => l.slice(5).trim()).join("\n")
      if (!data || data === "[DONE]") continue
      try { yield JSON.parse(data) } catch { /* ignore */ }
    }
  }
}

async function runEventLoop(): Promise<void> {
  let attempt = 0
  while (!streamAbort) {
    try {
      state.connection = "connected"
      debug("SSE connected")
      for await (const ev of rawStream()) {
        attempt = 0
        if (TRACE) errLine(`[trace] ${ev?.type} sid=${sidOf(ev) ?? "?"}`)
        await bus.publish(ev)
      }
    } catch (e) {
      if (streamAbort) return
      state.connection = "reconnecting"
      attempt++
      if (attempt > 20) {
        state.connection = "disconnected"
        errLine(`\n✗ SSE gave up after 20 attempts: ${(e as Error).message}`)
        return
      }
      const delay = Math.min(500 * 2 ** Math.min(attempt, 6), 30_000)
      debug(`SSE retry ${attempt} in ${delay}ms`)
      await new Promise((r) => setTimeout(r, delay))
    }
  }
}

function sidOf(ev: any): string | undefined {
  const p = ev?.properties ?? ev?.data ?? ev
  return (
    p?.sessionID ??
    p?.sessionId ??
    p?.info?.sessionID ??
    p?.part?.sessionID ??
    p?.request?.sessionID ??
    undefined
  )
}

// ───────────────────────────────────────────────────────────────────────────
//  8. SESSION HELPERS
// ───────────────────────────────────────────────────────────────────────────
async function resolveDirectory(): Promise<string> {
  try {
    const r = await api<any>("GET", `/api/file?directory=${encodeURIComponent(CWD)}`)
    if (r?.location?.directory) return r.location.directory
  } catch { /* fall through */ }
  try {
    const r = await api<any>("GET", "/api/location")
    if (r?.directory) return r.directory
  } catch { /* fall through */ }
  return CWD
}

async function createSession(title: string, parentID?: string): Promise<string> {
  const body: any = { title, directory: state.directory }
  if (parentID) body.parentID = parentID
  const s = await api<{ id: string }>("POST", "/api/session", body)
  return s.id
}

async function listSessions(opts?: { parentID?: string | null; limit?: number }): Promise<any[]> {
  const q = new URLSearchParams({ directory: state.directory })
  if (opts?.parentID === null) q.set("parentID", "null")
  else if (opts?.parentID) q.set("parentID", opts.parentID)
  if (opts?.limit) q.set("limit", String(opts.limit))
  const r = await api<any[]>("GET", `/api/session?${q}`)
  return Array.isArray(r) ? r : []
}

async function pinModel(sid: string, spec: string): Promise<void> {
  const [providerID, modelID] = spec.includes("/") ? spec.split("/") : ["opencode", spec]
  await apiAny([
    { method: "POST", path: `/api/session/${sid}/model`, body: { model: { providerID, id: modelID } } },
    { method: "POST", path: `/api/session/${sid}/model`, body: { model: { providerID, modelID } } },
  ])
  state.currentModel = { providerID, modelID }
  const key = `${providerID}/${modelID}`
  state.recentModels = [key, ...state.recentModels.filter((m) => m !== key)].slice(0, 10)
}

async function pinAgent(sid: string, agent: string): Promise<void> {
  await api("POST", `/api/session/${sid}/agent`, { agent })
  state.currentAgent = agent
}

async function switchSession(sid: string): Promise<void> {
  const s = await api<any>("GET", `/api/session/${sid}`)
  state.sessionID = sid
  if (s?.model?.providerID && s?.model?.id) state.currentModel = { providerID: s.model.providerID, modelID: s.model.id }
  if (s?.agent) state.currentAgent = s.agent
  // app.tsx effect: send terminal environment on session enter
  void api("POST", `/api/session/${sid}/environment`, {
    variables: { TERM: process.env.TERM ?? "xterm-256color", SHELL: process.env.SHELL ?? "/bin/sh" },
  }).catch(() => {})
  line(`→ session ${sid}${s?.title ? ` (${s.title})` : ""}`)
}

async function fetchMessages(sid: string, query = ""): Promise<any[]> {
  const r = await api<any[]>("GET", `/api/session/${sid}/message${query}`)
  return Array.isArray(r) ? r : r ? [r] : []
}

function partsOf(msg: any): any[] {
  return msg?.content ?? msg?.parts ?? msg?.message?.content ?? []
}

function toolNameOf(part: any): string {
  if (!part) return "tool"
  const paths = [
    // direct
    "tool", "toolName", "tool_name", "name", "action", "kind", "permission",
    // wrapped in part
    "part.tool", "part.toolName", "part.name", "part.action", "part.kind",
    // wrapped in state
    "state.tool", "state.toolName", "state.name", "state.title",
    "part.state.tool", "part.state.toolName", "part.state.name", "part.state.title",
    // misc wrappers
    "data.tool", "data.name", "data.part.tool",
    "metadata.tool", "metadata.name",
    "input.tool", "input.name",
    "call.tool", "call.name", "call.toolName",
    "info.tool", "info.name",
    "properties.tool", "properties.name",
  ]
  for (const path of paths) {
    const v = path.split(".").reduce<any>((o, k) => (o == null ? o : o[k]), part)
    if (typeof v === "string" && v.trim()) return v
  }
  // Last resort — if we truly can't find a name, log the shape once
  if (!(toolNameOf as any)._warned) {
    ;(toolNameOf as any)._warned = true
    if (DEBUG) errLine(`[debug] unknown tool event shape: ${JSON.stringify(part).slice(0, 500)}`)
  }
  return "tool"
}
// ───────────────────────────────────────────────────────────────────────────
//  9. HITL — PERMISSION
// ───────────────────────────────────────────────────────────────────────────
async function replyPermission(reqID: string, sid: string, reply: "once" | "always" | "reject"): Promise<void> {
  const candidates = [
    { method: "POST", path: `/permission/${reqID}/reply`, body: { reply } },
    { method: "POST", path: `/api/session/${sid}/permission/${reqID}/reply`, body: { reply } },
    { method: "POST", path: `/api/session/${sid}/permission/${reqID}/reply`, body: { decision: reply } },
  ]
  let lastErr: Error | null = null
  for (const c of candidates) {
    try { await api(c.method, c.path, c.body); return }
    catch (e) { lastErr = e as Error }
  }
  if (lastErr?.message?.includes("404")) {
    errLine(`  ⚠ permission reply 404 — command may have already run`)
    return
  }
  throw lastErr ?? new Error("permission reply failed")
}

async function onPermissionAsked(ev: any): Promise<void> {
  const p = ev?.properties ?? ev?.data ?? ev
  const reqID = String(p?.id ?? p?.requestID ?? p?.requestId ?? p?.permissionID ?? "")
  const sid = String(p?.sessionID ?? state.sessionID ?? "")
  if (!reqID || !sid) return
  if (state.pendingPermissions.has(reqID)) return

  const permission = String(p?.permission ?? p?.tool?.name ?? p?.tool ?? p?.action ?? "tool")
  const patterns: string[] = Array.isArray(p?.patterns) ? p.patterns : []

  state.pendingPermissions.set(reqID, { id: reqID, sessionID: sid, permission, patterns, metadata: p?.metadata })

  if (AUTO_APPROVE) {
    line(`\n  🔐 ${permission}${patterns.length ? ` [${patterns.slice(0, 3).join(", ")}]` : ""} → once`)
    try { await replyPermission(reqID, sid, "once") }
    catch (e) { errLine(`  ✗ ${(e as Error).message}`) }
    state.pendingPermissions.delete(reqID)
    return
  }

  if (!canPrompt()) {
    errLine(`\n  🔐 ${permission} — no TTY, auto-rejecting`)
    try { await replyPermission(reqID, sid, "reject") } catch { /* ignore */ }
    state.pendingPermissions.delete(reqID)
    return
  }

  line(`\n  🔐 ${permission}`)
  if (patterns.length) line(`     ${patterns.join(", ").slice(0, 300)}`)
  const a = (await readLine("     reply (once/always/reject): ")).trim().toLowerCase()
  const reply = (["once", "always", "reject"].includes(a) ? a : "once") as "once" | "always" | "reject"
  try { await replyPermission(reqID, sid, reply) }
  catch (e) { errLine(`  ✗ ${(e as Error).message}`) }
  state.pendingPermissions.delete(reqID)
}

bus.on("permission.asked", onPermissionAsked)
bus.on("permission.v2.asked", onPermissionAsked)
bus.on("permission.updated", onPermissionAsked)
bus.on("permission.replied", (ev) => {
  const p = ev?.properties ?? ev?.data ?? ev
  const id = p?.requestID ?? p?.permissionID ?? p?.id
  if (id) state.pendingPermissions.delete(String(id))
})

// ───────────────────────────────────────────────────────────────────────────
//  10. HITL — FORM / QUESTION
// ───────────────────────────────────────────────────────────────────────────
function extractForm(ev: any): PendingForm | null {
  const p = ev?.properties ?? ev?.data ?? ev
  const f = p?.form ?? p?.data?.form ?? p
  const id = f?.id ?? f?.formID ?? f?.formId ?? p?.requestID
  if (!id) return null
  return {
    id: String(id),
    sessionID: String(f?.sessionID ?? p?.sessionID ?? state.sessionID ?? ""),
    title: String(f?.title ?? p?.title ?? "Agent question"),
    fields: Array.isArray(f?.fields) ? f.fields : Array.isArray(p?.questions) ? p.questions : [],
  }
}

function optionValue(field: any, idx: number): any {
  const opts = field?.options ?? []
  const o = opts[idx] ?? opts[0]
  return o && typeof o === "object" ? (o.value ?? o.label) : o
}

async function replyForm(formID: string, sid: string, answer: Record<string, any>): Promise<void> {
  await apiAny([
    { method: "POST", path: `/api/session/${sid}/question/${formID}/reply`, body: { answer } },
    { method: "POST", path: `/api/session/${sid}/question/${formID}/reply`, body: { answers: answer } },
    { method: "POST", path: `/api/session/${sid}/form/${formID}/reply`, body: { answer } },
  ])
}

async function cancelForm(formID: string, sid: string): Promise<void> {
  await apiAny([
    { method: "POST", path: `/api/session/${sid}/question/${formID}/reject`, body: {} },
    { method: "POST", path: `/api/session/${sid}/form/${formID}/cancel`, body: {} },
  ]).catch(() => {})
}

async function handleForm(form: PendingForm): Promise<void> {
  if (state.pendingForms.has(form.id)) return
  state.pendingForms.set(form.id, form)

  const sid = form.sessionID || state.sessionID
  if (!sid) { state.pendingForms.delete(form.id); return }

  if (!canPrompt()) {
    errLine(`\n  ❓ ${form.title} — no TTY, rejecting form`)
    await cancelForm(form.id, sid)
    state.pendingForms.delete(form.id)
    return
  }

  line(`\n  ❓ ${form.title}`)
  const answer: Record<string, any> = {}

  try {
    for (const field of form.fields) {
      const key = String(field?.key ?? field?.name ?? "value")
      const type = String(field?.type ?? "string")
      const title = String(field?.title ?? field?.description ?? field?.question ?? key)
      const opts: any[] = Array.isArray(field?.options) ? field.options : []

      if (type === "boolean") {
        const v = (await readLine(`     ${title} (y/n): `)).trim().toLowerCase()
        answer[key] = v.startsWith("y")
        continue
      }
      if (type === "number" || type === "integer") {
        answer[key] = Number((await readLine(`     ${title}: `)).trim()) || 0
        continue
      }
      if (opts.length) {
        line(`     ${title}`)
        opts.forEach((o, i) => line(`       [${i + 1}] ${o?.label ?? o?.value}${o?.description ? ` — ${o.description}` : ""}`))
        const pick = (await readLine(`     pick (1-${opts.length}${type === "multiselect" ? ", comma-separated" : ""}): `)).trim()
        const idxs = pick.split(",").map((s) => parseInt(s.trim(), 10) - 1).filter((n) => n >= 0 && n < opts.length)
        if (!idxs.length) idxs.push(0)
        answer[key] = type === "multiselect" ? idxs.map((i) => optionValue(field, i)) : optionValue(field, idxs[0])
        continue
      }
      answer[key] = (await readLine(`     ${title}: `)).trim()
    }

    await replyForm(form.id, sid, answer)
    line(`  ✓ answered`)
  } catch (e) {
    errLine(`  ✗ form reply failed: ${(e as Error).message}`)
    await cancelForm(form.id, sid)
  } finally {
    state.pendingForms.delete(form.id)
  }
}

bus.on("form.created", (ev) => { const f = extractForm(ev); if (f) void handleForm(f) })
bus.on("question.asked", (ev) => { const f = extractForm(ev); if (f) void handleForm(f) })
bus.on("form.cancelled", (ev) => { const f = extractForm(ev); if (f) state.pendingForms.delete(f.id) })

// ───────────────────────────────────────────────────────────────────────────
//  11. SUBAGENT REGISTRY
// ───────────────────────────────────────────────────────────────────────────
interface SubagentTask {
  id: string; parentID: string; prompt: string
  status: "running" | "done" | "failed"
  depth: number; startedAt: number; finishedAt?: number
  result?: string; error?: string
}

class SubagentRegistry {
  tasks = new Map<string, SubagentTask>()
  private byParent = new Map<string, Set<string>>()

  async spawn(opts: { parentID: string; prompt: string; model?: string; depth?: number }): Promise<SubagentTask> {
    const depth = opts.depth ?? 0
    if (depth >= MAX_SUBAGENT_DEPTH) throw new Error(`max subagent depth (${MAX_SUBAGENT_DEPTH}) exceeded`)
    const childID = await createSession(`sub: ${opts.prompt.slice(0, 40)}`, opts.parentID)
    if (opts.model) await pinModel(childID, opts.model).catch(() => {})
    await api("POST", `/api/session/${childID}/prompt`, { text: opts.prompt })
    const task: SubagentTask = { id: childID, parentID: opts.parentID, prompt: opts.prompt, status: "running", depth, startedAt: Date.now() }
    this.tasks.set(childID, task)
    if (!this.byParent.has(opts.parentID)) this.byParent.set(opts.parentID, new Set())
    this.byParent.get(opts.parentID)!.add(childID)
    line(`\n  🐝 spawned ${childID} (depth ${depth})`)
    return task
  }

  async collect(childID: string, timeoutMs = 300_000): Promise<string> {
    const task = this.tasks.get(childID)
    if (!task) throw new Error(`unknown subagent ${childID}`)
    const deadline = Date.now() + timeoutMs
    while (Date.now() < deadline) {
      if (task.status === "done") return task.result ?? ""
      if (task.status === "failed") throw new Error(task.error ?? "failed")
      try {
        const msgs = await fetchMessages(childID, "?limit=1")
        const last = msgs.filter((m: any) => (m?.info?.role ?? m?.role) === "assistant").pop()
        if (last) {
          const text = partsOf(last).filter((p: any) => p?.type === "text").map((p: any) => p.text).join("")
          if (text.trim()) { task.status = "done"; task.result = text; task.finishedAt = Date.now(); return text }
        }
      } catch { /* not ready */ }
      await new Promise((r) => setTimeout(r, 1000))
    }
    throw new Error(`subagent ${childID} timed out`)
  }

  all(): SubagentTask[] { return [...this.tasks.values()] }
  markDone(sid: string, ok: boolean, error?: string): void {
    const t = this.tasks.get(sid); if (!t) return
    t.status = ok ? "done" : "failed"; if (!ok) t.error = error; t.finishedAt = Date.now()
  }
}

const subagents = new SubagentRegistry()

// ───────────────────────────────────────────────────────────────────────────
//  12. BUS SUBSCRIBERS
// ───────────────────────────────────────────────────────────────────────────
const printedText = new Set<string>()
let activeTurnSid: string | null = null
let turnFinish: ((reason: string) => void) | null = null

function emitText(partID: string | undefined, text: string): void {
  if (!text) return
  if (partID) { if (printedText.has(partID)) return; printedText.add(partID) }
  out(text)
}

function onTextDelta(ev: any): void {
  const p = ev?.properties ?? ev?.data ?? ev
  if (activeTurnSid && sidOf(ev) && sidOf(ev) !== activeTurnSid) return
  const field = String(p?.field ?? "text")
  const delta = typeof p?.delta === "string" ? p.delta : typeof p?.text === "string" ? p.text : ""
  const partID = p?.partID ?? p?.partId ?? p?.part?.id
  if (!delta) return
  if (field === "reasoning") { out(`\x1b[2m${delta}\x1b[0m`); return }
  emitText(partID, delta)
}

bus.on("session.text.delta", onTextDelta)
bus.on("session.next.text.delta", onTextDelta)
bus.on("message.part.delta", onTextDelta)

bus.on("message.part.updated", (ev) => {
  const p = ev?.properties ?? ev?.data ?? ev
  const part = p?.part
  if (!part?.id) return
  if (activeTurnSid && sidOf(ev) && sidOf(ev) !== activeTurnSid) return
  if (part.type === "text" && typeof part.text === "string" && part.text.trim()) {
    emitText(part.id, part.text); return
  }
  if (part.type === "tool") {
  const status = part.state?.status ?? "?"
  const key = `tool:${part.id}:${status}`
  if (printedText.has(key)) return
  printedText.add(key)
  const name = toolNameOf(part)
  const inp = shortInput(part)

  if (status === "running" || status === "pending") {
    line(`\n  🔧 ${name}${inp ? `(${inp})` : ""}…`)
  } else if (status === "completed" || status === "success") {
    const o = toolOutputOf(part)
    line(`\n  ✓ ${name}${o ? ` → ${o}` : ""}`)
  } else if (status === "error" || status === "failed") {
    line(`\n  ✗ ${name} → ${toolErrOf(part)}`)
  }
}
})

function toolInputOf(p: any): Record<string, any> {
  const candidates = [
    p?.input, p?.part?.state?.input, p?.part?.input,
    p?.state?.input, p?.data?.input,
  ]
  for (const c of candidates) {
    if (c && typeof c === "object" && !Array.isArray(c)) return c as Record<string, any>
  }
  return {}
}

function toolOutputOf(p: any): string {
  const candidates = [
    p?.output, p?.result,
    p?.part?.state?.output, p?.part?.output,
    p?.state?.output, p?.data?.output,
  ]
  for (const c of candidates) {
    if (c == null) continue
    if (typeof c === "string") return c.slice(0, 300)
    try { return JSON.stringify(c).slice(0, 300) } catch { /* ignore */ }
  }
  return ""
}

function shortInput(p: any): string {
  const input = toolInputOf(p)
  return Object.entries(input)
    .map(([k, v]) => `${k}=${String(typeof v === "object" ? JSON.stringify(v) : v).slice(0, 40)}`)
    .join(", ")
    .slice(0, 120)
}

function toolErrOf(p: any): string {
  const candidates = [p?.error, p?.part?.state?.error, p?.part?.error, p?.state?.error]
  for (const c of candidates) {
    if (c == null) continue
    if (typeof c === "string") return c.slice(0, 200)
    try { return JSON.stringify(c).slice(0, 200) } catch { /* ignore */ }
  }
  return "failed"
}

bus.on("session.tool.called", (ev) => {
  const p = ev?.properties ?? ev?.data ?? ev
  if (activeTurnSid && sidOf(ev) && sidOf(ev) !== activeTurnSid) return
  const name = toolNameOf(p)
  const inp = shortInput(p)
  line(`\n  🔧 ${name}${inp ? `(${inp})` : ""}…`)
  if (DEBUG && name === "tool") {
    errLine(`[debug] session.tool.called keys: ${Object.keys(p ?? {}).join(", ")}`)
  }
})

bus.on("session.tool.success", (ev) => {
  const p = ev?.properties ?? ev?.data ?? ev
  if (activeTurnSid && sidOf(ev) && sidOf(ev) !== activeTurnSid) return
  const name = toolNameOf(p)
  const out = toolOutputOf(p)
  line(`\n  ✓ ${name}${out ? ` → ${out}` : ""}`)
})

bus.on("session.tool.failed", (ev) => {
  const p = ev?.properties ?? ev?.data ?? ev
  if (activeTurnSid && sidOf(ev) && sidOf(ev) !== activeTurnSid) return
  const name = toolNameOf(p)
  line(`\n  ✗ ${name} → ${toolErrOf(p)}`)
})

for (const t of ["session.execution.succeeded", "session.execution.failed", "session.execution.interrupted"] as const) {
  bus.on(t, (ev) => {
    const sid = sidOf(ev)
    const p = ev?.properties ?? ev?.data ?? ev
    subagents.markDone(sid ?? "", t === "session.execution.succeeded", p?.error ? JSON.stringify(p.error) : undefined)
    if (activeTurnSid && sid === activeTurnSid) {
      if (t === "session.execution.failed") {
        const err = p?.error ?? {}
        line(`\n✗ execution failed: ${typeof err === "string" ? err : JSON.stringify(err, null, 2).slice(0, 500)}`)
      }
      if (t === "session.execution.interrupted") line(`\n⚠ execution interrupted`)
      line(""); turnFinish?.("ok")
    }
  })
}

bus.on("session.status", (ev) => {
  const p = ev?.properties ?? ev?.data ?? ev
  if ((p?.status?.type === "idle" || p?.status === "idle") && activeTurnSid && sidOf(ev) === activeTurnSid) { line(""); turnFinish?.("ok") }
})
bus.on("session.idle", (ev) => { if (activeTurnSid && sidOf(ev) === activeTurnSid) { line(""); turnFinish?.("ok") } })
bus.on("session.error", (ev) => {
  if (activeTurnSid && sidOf(ev) === activeTurnSid) {
    line(`\n✗ session error: ${JSON.stringify(ev?.properties ?? ev?.data ?? ev).slice(0, 500)}`)
    turnFinish?.("error")
  }
})

bus.on("tui.toast.show", (ev) => {
  const p = ev?.properties ?? ev?.data ?? ev
  toast({ title: p?.title, message: String(p?.message ?? ""), variant: p?.variant })
})
bus.on("tui.session.select", (ev) => {
  const p = ev?.properties ?? ev?.data ?? ev
  if (p?.sessionID) void switchSession(p.sessionID).catch(() => {})
})
bus.on("session.deleted", (ev) => {
  const p = ev?.properties ?? ev?.data ?? ev
  const sid = p?.sessionID; if (!sid) return
  state.sessions = state.sessions.filter((s) => s.id !== sid)
  if (state.sessionID === sid) { state.sessionID = null; line(`\nℹ the current session was deleted`) }
})

// ───────────────────────────────────────────────────────────────────────────
//  13. TURN RUNNER
// ───────────────────────────────────────────────────────────────────────────
async function runTurn(prompt: string): Promise<void> {
  if (!state.sessionID) throw new Error("no active session — use /new")
  const sid = state.sessionID
  printedText.clear()

  line(`\n▶ ${prompt}\n`)

  const done = new Promise<void>((resolve) => {
    let settled = false
    const finish = (reason: string) => {
      if (settled) return; settled = true
      activeTurnSid = null; turnFinish = null
      if (reason !== "ok") line(`[${reason}]`)
      resolve()
    }
    activeTurnSid = sid; turnFinish = finish
    setTimeout(() => finish("timeout"), 900_000)
  })

  await api("POST", `/api/session/${sid}/prompt`, { text: prompt })

  // Fallback: POST /wait blocks ≤30s polling until idle (204)
  try { await api("POST", `/api/session/${sid}/wait`) } catch { /* ignore; SSE will resolve */ }

  await done

  try {
    const msgs = await fetchMessages(sid)
    const assistants = msgs.filter((m: any) => (m?.info?.role ?? m?.role) === "assistant")
    for (const m of assistants) {
      for (const part of partsOf(m)) {
        if (part?.type === "text" && part.text?.trim() && part.id && !printedText.has(part.id)) {
          out(part.text); printedText.add(part.id)
        }
      }
    }
    line("")
  } catch { /* ignore */ }
}

// ───────────────────────────────────────────────────────────────────────────
//  14. COMMANDS
// ───────────────────────────────────────────────────────────────────────────
interface Command { name: string; title: string; group: string; slash?: string[]; run: (arg?: string) => Promise<void> | void }
const commands: Command[] = []
const cmd = (c: Command) => commands.push(c)

function findCommand(input: string): { cmd: Command; args: string } | null {
  const body = input.startsWith("/") ? input.slice(1) : input
  const [name, ...rest] = body.split(/\s+/)
  const args = rest.join(" ")
  for (const c of commands) {
    if (c.name === name || c.slash?.includes(name)) return { cmd: c, args }
  }
  return null
}

// ── Session ────────────────────────────────────────────────────────────
cmd({ name: "session.new", title: "New session", group: "Session", slash: ["new"], run: async () => {
  const sid = await createSession("session")
  if (state.currentModel) await pinModel(sid, `${state.currentModel.providerID}/${state.currentModel.modelID}`).catch(() => {})
  await switchSession(sid)
}})
cmd({ name: "session.list", title: "List sessions", group: "Session", slash: ["sessions", "resume"], run: async () => {
  state.sessions = await listSessions()
  if (!state.sessions.length) return line(`(no sessions in ${state.directory})`)
  line(`${"ID".padEnd(32)}  TITLE`)
  for (const s of state.sessions) line(`${s.id.padEnd(32)}  ${(s.title ?? "").slice(0, 60)}`)
}})
cmd({ name: "session.switch", title: "Switch session", group: "Session", slash: ["switch"], run: async (a) => {
  if (!a) return line("usage: /switch <sessionID>")
  await switchSession(a.trim())
}})
cmd({ name: "session.fork", title: "Fork current session", group: "Session", slash: ["fork"], run: async () => {
  if (!state.sessionID) return line("✗ no active session")
  const r = await api<{ id: string }>("POST", `/api/session/${state.sessionID}/fork`)
  line(`→ forked to ${r.id}`); await switchSession(r.id)
}})
cmd({ name: "session.delete", title: "Delete session", group: "Session", slash: ["delete"], run: async (a) => {
  const sid = a?.trim() || state.sessionID
  if (!sid) return line("✗ no session")
  await api("DELETE", `/api/session/${sid}`)
  if (sid === state.sessionID) state.sessionID = null
  line(`→ deleted ${sid}`)
}})
cmd({ name: "session.abort", title: "Abort running session", group: "Session", slash: ["abort", "interrupt"], run: async () => {
  if (!state.sessionID) return line("✗ no active session")
  try { await api("POST", `/api/session/${state.sessionID}/interrupt`) }
  catch { await api("POST", `/api/session/${state.sessionID}/abort`) }
  line("→ aborted")
}})
cmd({ name: "session.compact", title: "Compact session context", group: "Session", slash: ["compact"], run: async () => {
  if (!state.sessionID) return line("✗ no active session")
  await api("POST", `/api/session/${state.sessionID}/compact`)
  line("✓ compacted")
}})
cmd({ name: "session.context", title: "View session context", group: "Session", slash: ["context"], run: async () => {
  if (!state.sessionID) return line("✗ no active session")
  const r = await api<any[]>("GET", `/api/session/${state.sessionID}/context`).catch(() => null)
  line(r ? JSON.stringify(r, null, 2) : "(context unavailable)")
}})
cmd({ name: "session.diff", title: "View session diff", group: "Session", slash: ["diff"], run: async () => {
  if (!state.sessionID) return line("✗ no active session")
  const r = await api<any>("GET", `/api/session/${state.sessionID}/diff`).catch(() => null)
  line(r ? JSON.stringify(r, null, 2) : "(diff unavailable)")
}})
cmd({ name: "session.shell", title: "Run shell command", group: "Session", slash: ["shell", "sh"], run: async (a) => {
  if (!a || !state.sessionID) return line("usage: /shell <command>")
  const agent = state.currentAgent ?? "build"
  const r = await api<any>("POST", `/api/session/${state.sessionID}/shell`, { agent, command: a })
  line(JSON.stringify(r, null, 2).slice(0, 2000))
}})
cmd({ name: "session.command", title: "Run slash command", group: "Session", slash: ["command"], run: async (a) => {
  if (!a || !state.sessionID) return line("usage: /command /preset or /goal <text>")
  const [cmdName, ...rest] = a.split(/\s+/)
  await api("POST", `/api/session/${state.sessionID}/command`, { command: cmdName, args: rest.join(" ") })
  line(`✓ command ${cmdName} sent`)
}})

// ── Model ──────────────────────────────────────────────────────────────
cmd({ name: "model.list", title: "List models", group: "Model", slash: ["models"], run: async () => {
  state.models = await api<any[]>("GET", "/api/model")
  for (const m of state.models) {
    const spec = `${m.providerID}/${m.id}`
    const cur = state.currentModel?.providerID === m.providerID && state.currentModel?.modelID === m.id
    line(`  ${spec}${cur ? " ← current" : ""}`)
  }
}})
cmd({ name: "model.switch", title: "Switch model", group: "Model", slash: ["model"], run: async (a) => {
  if (!a || !state.sessionID) return line("usage: /model <provider/model>")
  await pinModel(state.sessionID, a.trim()); line(`→ ${a.trim()}`)
}})
cmd({ name: "model.favorite", title: "Toggle favorite", group: "Model", slash: ["favorite"], run: (a) => {
  const spec = a?.trim() || (state.currentModel ? `${state.currentModel.providerID}/${state.currentModel.modelID}` : null)
  if (!spec) return line("usage: /favorite <provider/model>")
  if (state.favorites.has(spec)) state.favorites.delete(spec); else state.favorites.add(spec)
  line(`→ ${spec} ${state.favorites.has(spec) ? "★" : "not favorite"}`)
}})

// ── Agent ──────────────────────────────────────────────────────────────
cmd({ name: "agent.list", title: "List agents", group: "Agent", slash: ["agents"], run: async () => {
  state.agents = await api<any[]>("GET", "/api/agent")
  for (const a of state.agents) line(`  ${a.id}${state.currentAgent === a.id ? " ← current" : ""}  ${a.description ?? ""}`)
}})
cmd({ name: "agent.switch", title: "Switch agent", group: "Agent", slash: ["agent"], run: async (a) => {
  if (!a || !state.sessionID) return line("usage: /agent <name>")
  await pinAgent(state.sessionID, a.trim()); line(`→ ${a.trim()}`)
}})

// ── MCP ────────────────────────────────────────────────────────────────
cmd({ name: "mcp.list", title: "List MCP servers", group: "MCP", slash: ["mcps"], run: async () => {
  state.mcps = await api<any[]>("GET", "/api/mcp")
  if (!state.mcps.length) return line("(no MCP servers)")
  for (const m of state.mcps) line(`  ${m.name.padEnd(24)} ${m.status?.status ?? m.status ?? "?"}`)
}})
cmd({ name: "mcp.auth", title: "Auth MCP server", group: "MCP", slash: ["mcp.auth"], run: async (a) => {
  if (!a) return line("usage: /mcp.auth <server>")
  await api("POST", `/api/mcp/${a.trim()}/oauth/authorize`, {}).catch((e) => line(`✗ ${e.message}`))
  line(`→ auth requested for ${a.trim()}`)
}})

// ── HITL inspection ────────────────────────────────────────────────────
cmd({ name: "permissions", title: "Pending permissions", group: "HITL", slash: ["perms"], run: async () => {
  const globals = await api<any[]>("GET", "/api/permission/request").catch(() => [])
  const session = state.sessionID ? await api<any[]>("GET", `/api/session/${state.sessionID}/permission`).catch(() => []) : []
  const all = [...(Array.isArray(globals) ? globals : []), ...(Array.isArray(session) ? session : [])]
  if (!all.length) return line("(no pending permissions)")
  for (const p of all) line(`  ${p.id ?? p.requestID}  ${p.permission ?? p.tool ?? "?"}`)
}})
cmd({ name: "forms", title: "Pending forms", group: "HITL", slash: ["questions"], run: async () => {
  if (!state.sessionID) return line("✗ no active session")
  const qs = await api<any[]>("GET", `/api/session/${state.sessionID}/question`).catch(() => [])
  if (!qs.length) return line("(no pending questions)")
  for (const q of qs) line(`  ${q.id ?? q.requestID}  ${q.title ?? ""}`)
}})

// ── Subagent ───────────────────────────────────────────────────────────
cmd({ name: "spawn", title: "Spawn subagent", group: "Subagent", slash: ["spawn"], run: async (a) => {
  if (!a || !state.sessionID) return line("usage: /spawn <prompt> [--model provider/model]")
  const [prompt, modelFlag] = a.split(" --model ")
  const t = await subagents.spawn({ parentID: state.sessionID, prompt: prompt.trim(), model: modelFlag?.trim() })
  line(`  child: ${t.id}\n  use /collect ${t.id}`)
}})
cmd({ name: "collect", title: "Collect subagent result", group: "Subagent", slash: ["collect"], run: async (a) => {
  if (!a) return line("usage: /collect <childID>")
  out(`⏳ waiting for ${a}…`)
  const text = await subagents.collect(a.trim())
  line(`\n── subagent result ──\n${text}`)
}})
cmd({ name: "subagents", title: "List subagents", group: "Subagent", slash: ["subs"], run: () => {
  const all = subagents.all()
  if (!all.length) return line("(no subagents)")
  line(`${"ID".padEnd(32)} ${"STATUS".padEnd(9)} DEPTH PROMPT`)
  for (const t of all) line(`${t.id.padEnd(32)} ${t.status.padEnd(9)} ${String(t.depth).padEnd(5)} ${t.prompt.slice(0, 40)}`)
}})

// ── System ─────────────────────────────────────────────────────────────
cmd({ name: "status", title: "Show status", group: "System", slash: ["status"], run: async () => {
  try { state.info = await api<any>("GET", "/api/info") } catch { /* ignore */ }
  line(`directory : ${state.directory}`)
  line(`connection: ${state.connection}`)
  line(`session   : ${state.sessionID ?? "-"}`)
  line(`model     : ${state.currentModel ? `${state.currentModel.providerID}/${state.currentModel.modelID}` : "-"}`)
  line(`agent     : ${state.currentAgent ?? "-"}`)
  line(`server    : ${state.info ? JSON.stringify(state.info).slice(0, 200) : "-"}`)
  line(`subagents : ${subagents.all().length}`)
  line(`pending   : ${state.pendingPermissions.size} perms, ${state.pendingForms.size} forms`)
}})
cmd({ name: "usage", title: "Session usage", group: "System", slash: ["usage"], run: async () => {
  if (!state.sessionID) return line("✗ no active session")
  const r = await api<any>("GET", `/api/experimental/session/${state.sessionID}/stats`).catch(() => null)
  line(r ? JSON.stringify(r, null, 2) : "(stats unavailable)")
}})
cmd({ name: "providers", title: "List providers", group: "System", slash: ["providers"], run: async () => {
  const r = await api<any>("GET", "/api/provider")
  state.providers = Array.isArray(r?.all) ? r.all : Array.isArray(r) ? r : []
  for (const p of state.providers) line(`  ${p.id}  ${p.name ?? ""}`)
}})
cmd({ name: "settings", title: "View/update config", group: "System", slash: ["settings", "config"], run: async (a) => {
  if (!a) {
    state.config = await api<any>("GET", "/api/config").catch(() => null)
    return line(state.config ? JSON.stringify(state.config, null, 2) : "(config unavailable)")
  }
  try {
    const patch = JSON.parse(a)
    await api("PATCH", "/api/config", patch)
    line("✓ config updated")
  } catch (e) { line(`✗ ${(e as Error).message}`) }
}})
cmd({ name: "reload", title: "Reload configuration", group: "System", slash: ["reload"], run: async () => {
  await api("POST", "/api/location/reload").catch(() => {})
  line("✓ configuration reloaded")
}})
cmd({ name: "pair", title: "Pair device", group: "System", slash: ["pair", "web"], run: async () => {
  const r = await api<any>("POST", "/api/pair", {}).catch(() => null)
  line(r?.url ? `→ pair with: ${r.url}` : JSON.stringify(r, null, 2))
}})
cmd({ name: "restart", title: "Restart service", group: "System", slash: ["restart"], run: async () => {
  line("→ run: opencode service restart")
  const { spawn } = await import("node:child_process")
  const child = spawn("opencode", ["service", "restart"], { stdio: "inherit" })
  await new Promise<void>((r) => child.on("exit", () => r()))
}})
cmd({ name: "update", title: "Update OpenCode", group: "System", slash: ["update"], run: async () => {
  const { spawn } = await import("node:child_process")
  const child = spawn("opencode", ["upgrade"], { stdio: "inherit" })
  await new Promise<void>((r) => child.on("exit", () => r()))
}})
cmd({ name: "connect", title: "Connect provider", group: "System", slash: ["connect", "login", "auth"], run: async (a) => {
  if (!a) return line("usage: /connect <provider> (e.g. /connect groq)")
  line(`→ run: opencode auth login ${a.trim()} --method key`)
}})
cmd({ name: "debug", title: "Debug info", group: "System", slash: ["debug"], run: async () => {
  const info = await api<any>("GET", "/api/info").catch(() => null)
  line(JSON.stringify(info, null, 2))
}})
cmd({ name: "help", title: "Show help", group: "System", slash: ["help", "?"], run: () => printHelp() })
cmd({ name: "quit", title: "Exit", group: "System", slash: ["quit", "exit", "q"], run: () => {
  state.exited = true; finish(); process.exit(0)
}})

function printHelp(): void {
  line("")
  const groups = new Map<string, Command[]>()
  for (const c of commands) {
    if (!groups.has(c.group)) groups.set(c.group, [])
    groups.get(c.group)!.push(c)
  }
  for (const [g, list] of groups) {
    line(`  ${g}:`)
    for (const c of list) line(`    /${(c.slash?.[0] ?? c.name).padEnd(12)} ${c.title}`)
    line("")
  }
  line("  Plain text (no /) sends a prompt to the agent.")
  line("")
}

// ───────────────────────────────────────────────────────────────────────────
//  15. MAIN + REPL + CLEANUP
// ───────────────────────────────────────────────────────────────────────────
async function main(): Promise<void> {
  const argv = process.argv.slice(2)
  let oneShot: string | undefined
  let continueLast = false
  let sessionArg: string | undefined
  let modelArg: string | undefined
  let fork = false

  for (let i = 0; i < argv.length; i++) {
    const a = argv[i]
    if (a === "-c" || a === "--continue") continueLast = true
    else if (a === "-s" || a === "--session") sessionArg = argv[++i]
    else if (a === "-m" || a === "--model") modelArg = argv[++i]
    else if (a === "--fork") fork = true
    else if (a === "-h" || a === "--help") { line(HELP); return }
    else oneShot = (oneShot ? oneShot + " " : "") + a
  }

  state.directory = await resolveDirectory()
  line(`→ directory : ${state.directory}`)
  line(`→ server    : ${BASE}`)

  state.models = (await api<any[]>("GET", "/api/model").catch(() => [])) ?? []
  state.agents = (await api<any[]>("GET", "/api/agent").catch(() => [])) ?? []

  const spec = modelArg ?? DEFAULT_MODEL
  const [p, m] = spec.includes("/") ? spec.split("/") : ["opencode", spec]
  state.currentModel = { providerID: p, modelID: m }
  state.recentModels = [`${p}/${m}`]

  void runEventLoop()
  await waitConnected(10_000)

  if (continueLast) {
    const latest = (await listSessions({ parentID: null, limit: 1 }))[0]
    if (latest) await switchSession(latest.id)
  } else if (sessionArg) {
    if (fork) {
      const r = await api<{ id: string }>("POST", `/api/session/${sessionArg}/fork`)
      await switchSession(r.id)
    } else {
      await switchSession(sessionArg)
    }
  }

  if (!state.sessionID) {
    state.sessionID = await createSession(oneShot ? oneShot.slice(0, 40) : "session")
    line(`→ session   : ${state.sessionID}`)
  }

  await pinModel(state.sessionID, `${p}/${m}`).catch((e) => errLine(`⚠ model pin failed: ${(e as Error).message}`))
  line(`→ model     : ${p}/${m}`)

  mcpTimer = setInterval(async () => {
    try { state.mcps = (await api<any[]>("GET", "/api/mcp")) ?? [] } catch { /* not ready */ }
  }, 30_000)

  if (oneShot) {
    await runTurn(oneShot)
    if (process.env.MYAGENT_REPL !== "1") { finish(); process.exit(0) }
  }

  line("\ntype /help for commands, /quit to exit\n")
  await repl()
  finish()
  process.exit(0)
}

async function waitConnected(timeoutMs: number): Promise<void> {
  const end = Date.now() + timeoutMs
  while (Date.now() < end) {
    if (state.connection === "connected") return
    await new Promise((r) => setTimeout(r, 100))
  }
  errLine("⚠ SSE did not connect in time — streaming may be incomplete")
}

async function repl(): Promise<void> {
  const r = getRl()
  while (!state.exited) {
    const prefix = state.currentModel ? `[${state.currentModel.modelID}] ` : ""
    let input: string
    try { input = (await new Promise<string>((res) => r.question(`\n${prefix}> `, res))).trim() }
    catch { break }
    if (!input) continue
    if (input.startsWith("/")) {
      const hit = findCommand(input)
      if (!hit) { errLine(`unknown command: ${input.split(/\s+/)[0]} (try /help)`); continue }
      try { await hit.cmd.run(hit.args) } catch (e) { errLine(`✗ ${(e as Error).message}`) }
      continue
    }
    if (!state.sessionID) { errLine("✗ no active session — use /new"); continue }
    try { await runTurn(input) } catch (e) { errLine(`✗ ${(e as Error).message}`) }
  }
}

function finish(): void {
  streamAbort = true
  if (mcpTimer) { clearInterval(mcpTimer); mcpTimer = null }
  if (rl) { rl.close(); rl = null }
  if (state.sessionID) {
    line("")
    line(`session: ${state.sessionID}`)
    line(`resume : myagent --session ${state.sessionID}`)
  }
}

const HELP = `
myagent — full functional proxy of packages/tui/src/app.tsx

Usage: myagent [options] [prompt]

  -c, --continue          continue the latest session in this directory
  -s, --session <id>      resume a specific session
      --fork              fork the session before continuing
  -m, --model <spec>      model (provider/model)
  -h, --help              this help

Environment:
  OPENCODE_PORT              server port (default 4096)
  OPENCODE_BASE_URL          full base URL
  OPENCODE_SERVER_PASSWORD   server password (or from service.json)
  OPENCODE_MODEL             default model
  AUTO_APPROVE=1             auto-approve (default: ask)
  MAX_SUBAGENT_DEPTH         subagent nesting limit (default 3)
  DEBUG=1                    verbose logging
  MYAGENT_TRACE=1            log every SSE event
`

process.on("SIGINT", () => { line(""); finish(); process.exit(130) })

main().catch((e) => {
  errLine(`✗ ${e?.message ?? e}`)
  if (DEBUG) errLine(e?.stack ?? "")
  process.exit(1)
})