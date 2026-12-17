// ─────────────────────────────────────────────────────────────────────
//  OpenCode Parasite Client
//  TUI-equivalent agent driver: streaming, tools, permissions, REPL.
// ─────────────────────────────────────────────────────────────────────

const BASE = process.env.OPENCODE_BASE_URL ?? "http://127.0.0.1:4096"
const PW = process.env.OPENCODE_SERVER_PASSWORD ?? ""
const DEFAULT_MODEL = process.env.OPENCODE_MODEL ?? "opencode/tinsel-alpha-free"
const AUTO_APPROVE = process.env.AUTO_APPROVE !== "0"
const RESUME_SESSION = process.env.RESUME_SESSION

if (!PW) {
  console.error("✗ OPENCODE_SERVER_PASSWORD not set")
  process.exit(1)
}

const AUTH = "Basic " + Buffer.from(`opencode:${PW}`).toString("base64")

// ─────────────────────────────────────────────────────────────────────
//  HTTP helper
// ─────────────────────────────────────────────────────────────────────
async function api<T = any>(method: string, path: string, body?: any): Promise<T> {
  const res = await fetch(BASE + path, {
    method,
    headers: { "Content-Type": "application/json", Authorization: AUTH },
    body: body ? JSON.stringify(body) : undefined,
  })
  const text = await res.text()
  if (!res.ok) {
    throw new Error(`${method} ${path} → ${res.status}: ${text.slice(0, 500)}`)
  }
  if (!text) return null as T
  try {
    const parsed = JSON.parse(text)
    return (parsed && typeof parsed === "object" && "data" in parsed
      ? parsed.data
      : parsed) as T
  } catch {
    return text as unknown as T
  }
}

// ─────────────────────────────────────────────────────────────────────
//  SSE event stream (global /api/event, filtered per session)
// ─────────────────────────────────────────────────────────────────────
async function* eventStream(): AsyncGenerator<any> {
  const paths = ["/api/event", "/event"]
  let lastErr: any

  for (const path of paths) {
    try {
      const res = await fetch(`${BASE}${path}`, {
        headers: { Authorization: AUTH, Accept: "text/event-stream" },
      })
      if (!res.ok || !res.body) {
        lastErr = new Error(`${path} → ${res.status}`)
        continue
      }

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
          const data = block
            .split("\n")
            .filter((l) => l.startsWith("data:"))
            .map((l) => l.slice(5).trim())
            .join("\n")
          if (!data || data === "[DONE]") continue
          try {
            yield JSON.parse(data)
          } catch {}
        }
      }
    } catch (e) {
      lastErr = e
    }
  }

  throw lastErr ?? new Error("no SSE endpoint available")
}

// ─────────────────────────────────────────────────────────────────────
//  Event helpers
// ─────────────────────────────────────────────────────────────────────
function eventSessionID(e: any): string | undefined {
  const p = e?.properties ?? e?.data ?? e
  return (
    p?.sessionID ??
    p?.sessionId ??
    p?.info?.sessionID ??
    p?.part?.sessionID ??
    p?.message?.sessionID ??
    undefined
  )
}

function extractRole(msg: any): string {
  return String(
    msg?.info?.role ?? msg?.role ?? msg?.message?.role ?? "unknown",
  )
}

function extractParts(msg: any): any[] {
  const parts = msg?.parts ?? msg?.content ?? msg?.message?.content ?? []
  return Array.isArray(parts) ? parts : []
}

function extractError(msg: any): any {
  return msg?.info?.error ?? msg?.error ?? null
}

// ─────────────────────────────────────────────────────────────────────
//  Streaming renderer state
// ─────────────────────────────────────────────────────────────────────
interface Renderer {
  textPrinted: Set<string> // part IDs whose text has been fully emitted
  deltaBufs: Map<string, string> // accumulated delta text per part
  toolStates: Set<string> // part ID + status
  reasoningSeen: Set<string>
}

function newRenderer(): Renderer {
  return {
    textPrinted: new Set(),
    deltaBufs: new Map(),
    toolStates: new Set(),
    reasoningSeen: new Set(),
  }
}

function handleDelta(ev: any, r: Renderer): void {
  const p = ev?.properties ?? ev
  const partID = p?.partID ?? p?.partId ?? p?.part?.id
  const delta = p?.delta
  if (!partID || !delta) return

  if (delta.type === "text" && typeof delta.text === "string") {
    r.deltaBufs.set(partID, (r.deltaBufs.get(partID) ?? "") + delta.text)
    process.stdout.write(delta.text)
    r.textPrinted.add(partID)
    return
  }

  if (delta.type === "reasoning" && typeof delta.text === "string") {
    if (!r.reasoningSeen.has(partID)) {
      r.reasoningSeen.add(partID)
      process.stdout.write(`\n  💭 `)
    }
    process.stdout.write(delta.text)
  }
}

function handlePartUpdated(ev: any, r: Renderer): void {
  const p = ev?.properties ?? ev
  const part = p?.part
  if (!part?.id) return

  // ── Text part: only print if no deltas were seen for it ────────
  if (part.type === "text" && typeof part.text === "string") {
    if (r.textPrinted.has(part.id)) return
    if (r.deltaBufs.has(part.id)) return // streamed already
    process.stdout.write(part.text)
    r.textPrinted.add(part.id)
    return
  }

  // ── Reasoning part ──────────────────────────────────────────────
  if (part.type === "reasoning" && typeof part.text === "string") {
    if (r.reasoningSeen.has(part.id)) return
    r.reasoningSeen.add(part.id)
    process.stdout.write(`\n  💭 ${part.text.slice(0, 400)}…\n`)
    return
  }

  // ── Tool part: state machine ────────────────────────────────────
  if (part.type === "tool") {
    const status = String(part.state?.status ?? "?")
    const key = `${part.id}:${status}`
    if (r.toolStates.has(key)) return
    r.toolStates.add(key)

    const name = part.tool ?? part.name ?? "tool"
    const input = part.state?.input ?? part.input ?? {}
    const output = part.state?.output ?? part.output
    const error = part.state?.error ?? part.error

    const inputStr =
      typeof input === "object" && input !== null
        ? Object.entries(input)
            .map(([k, v]) => `${k}=${String(v).slice(0, 40)}`)
            .join(", ")
        : String(input)

    if (status === "running" || status === "pending") {
      process.stdout.write(`\n  🔧 ${name}(${inputStr.slice(0, 120)})…\n`)
    } else if (status === "completed" || status === "ok" || status === "success") {
      const out = typeof output === "string" ? output.slice(0, 400) : ""
      process.stdout.write(`\n  ✓ ${name}${out ? ` → ${out}` : ""}\n`)
    } else if (status === "error" || status === "failed") {
      process.stdout.write(`\n  ✗ ${name} → ${String(error).slice(0, 300)}\n`)
    }
  }
}

// ─────────────────────────────────────────────────────────────────────
//  Permission handling
// ─────────────────────────────────────────────────────────────────────
async function handlePermission(sid: string, ev: any): Promise<void> {
  const p = ev?.properties ?? ev
  const reqID = p?.id ?? p?.requestID ?? p?.requestId ?? p?.permissionID
  const tool = p?.tool?.name ?? p?.tool ?? p?.permission ?? p?.name ?? "unknown"
  const args = p?.args ?? p?.metadata ?? p?.arguments ?? {}

  if (!reqID) return

  if (AUTO_APPROVE) {
    process.stdout.write(`\n  🔐 ${tool} → auto-approved\n`)
    await api("POST", `/api/session/${sid}/permission/${reqID}/reply`, {
      reply: "once",
    }).catch((e) => {
      process.stdout.write(`  ✗ approve failed: ${e.message}\n`)
    })
    return
  }

  // Interactive prompt
  process.stdout.write(`\n  🔐 ${tool}\n`)
  if (typeof args === "object" && Object.keys(args).length) {
    process.stdout.write(`     ${JSON.stringify(args).slice(0, 300)}\n`)
  }
  process.stdout.write(`     reply (once/always/deny): `)

  const reply = await new Promise<string>((resolve) => {
    process.stdin.once("data", (d) => resolve(String(d).trim() || "once"))
  })

  await api("POST", `/api/session/${sid}/permission/${reqID}/reply`, {
    reply: reply || "once",
  }).catch((e) => {
    process.stdout.write(`  ✗ reply failed: ${e.message}\n`)
  })
}

// ─────────────────────────────────────────────────────────────────────
//  Run one prompt through the full agent loop
// ─────────────────────────────────────────────────────────────────────
async function runTurn(sid: string, prompt: string): Promise<void> {
  const r = newRenderer()
  process.stdout.write(`\n▶ ${prompt}\n\n`)
  await api("POST", `/api/session/${sid}/prompt`, { text: prompt })

  const iter = eventStream()[Symbol.asyncIterator]()

  while (true) {
    const { value: ev, done } = await iter.next()
    if (done) break

    const evSid = eventSessionID(ev)
    if (evSid && evSid !== sid) continue

    const type = String(ev?.type ?? "")
    const p = ev?.properties ?? ev

    switch (type) {
      case "message.part.delta":
        handleDelta(ev, r)
        break

      case "message.part.updated":
        handlePartUpdated(ev, r)
        break

      case "permission.asked":
      case "permission.requested":
      case "permission.updated":
        await handlePermission(sid, ev)
        break

      case "session.status":
        if (p?.status?.type === "idle" || p?.status === "idle") {
          process.stdout.write("\n")
          return
        }
        break

      case "session.idle":
        process.stdout.write("\n")
        return

      case "session.error": {
        const err = p?.error ?? p
        process.stdout.write(`\n✗ session error: ${JSON.stringify(err).slice(0, 500)}\n`)
        return
      }

      default:
        // ignore message.updated, session.updated, server.connected, etc.
        break
    }
  }
}

// ─────────────────────────────────────────────────────────────────────
//  Slash commands
// ─────────────────────────────────────────────────────────────────────
async function listModels(): Promise<string[]> {
  try {
    const models = await api<any[]>("GET", "/api/model")
    return (models ?? [])
      .map((m: any) =>
        m?.providerID && m?.id ? `${m.providerID}/${m.id}` : m?.id,
      )
      .filter(Boolean) as string[]
  } catch {
    return []
  }
}

async function spawnChild(
  parentSid: string,
  prompt: string,
  model?: string,
): Promise<string> {
  const child = await api<{ id: string }>("POST", "/api/session", {
    title: `parasite: ${prompt.slice(0, 40)}`,
    parentID: parentSid,
  })
  const childSid = child.id

  const spec = model ?? DEFAULT_MODEL
  const [providerID, id] = spec.includes("/") ? spec.split("/") : ["opencode", spec]
  await api("POST", `/api/session/${childSid}/model`, {
    model: { providerID, id },
  }).catch(() => {})

  await api("POST", `/api/session/${childSid}/prompt`, { text: prompt })
  return childSid
}

async function handleSlashCommand(
  cmd: string,
  sid: string,
  currentModel: string,
): Promise<{ handled: boolean; newModel?: string }> {
  const [name, ...rest] = cmd.slice(1).split(/\s+/)
  const arg = rest.join(" ")

  switch (name) {
    case "quit":
    case "exit":
    case "q":
      process.exit(0)

    case "help": {
      console.log(`
Commands:
  /help                 show this help
  /quit | /exit         exit
  /models               list available models
  /model <id>           switch model (e.g. /model opencode/tinsel-alpha-free)
  /status               show session info
  /spawn <prompt>       spawn a child agent (parallel free-model worker)
  /children             list child sessions
  /switch <sid>         switch to a different session
  <text>                send prompt to current agent
`)
      return { handled: true }
    }

    case "models": {
      const models = await listModels()
      console.log(`\n${models.length} models:\n`)
      for (const m of models) {
        const marker = m === currentModel ? " ← current" : ""
        console.log(`  ${m}${marker}`)
      }
      console.log()
      return { handled: true }
    }

    case "model": {
      if (!arg) {
        console.log(`current: ${currentModel}`)
        return { handled: true }
      }
      const spec = arg.trim()
      const [providerID, id] = spec.includes("/") ? spec.split("/") : ["opencode", spec]
      try {
        await api("POST", `/api/session/${sid}/model`, {
          model: { providerID, id },
        })
        console.log(`✓ model → ${spec}`)
        return { handled: true, newModel: spec }
      } catch (e: any) {
        console.log(`✗ switch failed: ${e.message}`)
        return { handled: true }
      }
    }

    case "status": {
      try {
        const s = await api<any>("GET", `/api/session/${sid}`)
        console.log(`\nsession: ${sid}`)
        console.log(`title:   ${s?.title ?? "?"}`)
        console.log(`model:   ${s?.model ? `${s.model.providerID}/${s.model.id}` : "?"}`)
        console.log(`parent:  ${s?.parentID ?? "-"}`)
        console.log()
      } catch (e: any) {
        console.log(`✗ status failed: ${e.message}`)
      }
      return { handled: true }
    }

    case "spawn": {
      if (!arg) {
        console.log("usage: /spawn <prompt> [model]")
        return { handled: true }
      }
      try {
        const childSid = await spawnChild(sid, arg)
        console.log(`✓ child spawned: ${childSid}`)
        console.log(`  use /switch ${childSid} to talk to it`)
      } catch (e: any) {
        console.log(`✗ spawn failed: ${e.message}`)
      }
      return { handled: true }
    }

    case "children": {
      try {
        const all = await api<any[]>("GET", `/api/session?parentID=${sid}`)
        if (!all?.length) {
          console.log("no children")
        } else {
          console.log(`\n${all.length} child session(s):\n`)
          for (const c of all) {
            console.log(`  ${c.id}  ${c.title ?? ""}`)
          }
          console.log()
        }
      } catch (e: any) {
        console.log(`✗ list failed: ${e.message}`)
      }
      return { handled: true }
    }

    case "switch": {
      if (!arg) {
        console.log("usage: /switch <sessionID>")
        return { handled: true }
      }
      // REPL main loop handles this by mutating sid — signal via newModel
      return { handled: true, newModel: `__switch__${arg.trim()}` }
    }

    default:
      console.log(`unknown command: /${name} (try /help)`)
      return { handled: true }
  }
}

// ─────────────────────────────────────────────────────────────────────
//  Main REPL
// ─────────────────────────────────────────────────────────────────────
async function main(): Promise<void> {
  const firstPrompt = process.argv.slice(2).join(" ").trim() || undefined

  console.log(`→ base   : ${BASE}`)
  console.log(`→ model  : ${DEFAULT_MODEL}`)
  console.log(`→ perms  : ${AUTO_APPROVE ? "auto-approve" : "interactive"}`)

  // Create or resume session
  let sid: string
  if (RESUME_SESSION) {
    sid = RESUME_SESSION
    console.log(`→ resume : ${sid}`)
  } else {
    const session = await api<{ id: string }>("POST", "/api/session", {
      title: "agent",
    })
    sid = session.id
    console.log(`→ session: ${sid}`)
  }

  // Pin model on fresh sessions
  let currentModel = DEFAULT_MODEL
  if (!RESUME_SESSION) {
    const [providerID, id] = currentModel.includes("/")
      ? currentModel.split("/")
      : ["opencode", currentModel]
    try {
      await api("POST", `/api/session/${sid}/model`, {
        model: { providerID, id },
      })
      console.log(`→ pinned : ${currentModel}`)
    } catch (e: any) {
      console.log(`⚠ pin failed: ${e.message}`)
    }
  }

  // First turn if argv prompt
  if (firstPrompt) {
    await runTurn(sid, firstPrompt)
  }

  // Interactive loop
  process.stdout.write("\n> ")
  for await (const line of console) {
    const text = line.trim()
    if (!text) {
      process.stdout.write("> ")
      continue
    }

    if (text.startsWith("/")) {
      const { newModel } = await handleSlashCommand(text, sid, currentModel)
      if (newModel?.startsWith("__switch__")) {
        sid = newModel.slice("__switch__".length)
        console.log(`→ switched to ${sid}`)
      } else if (newModel) {
        currentModel = newModel
      }
      process.stdout.write("> ")
      continue
    }

    try {
      await runTurn(sid, text)
    } catch (e: any) {
      console.log(`\n✗ turn failed: ${e.message}`)
    }
    process.stdout.write("> ")
  }
}

// ─────────────────────────────────────────────────────────────────────
//  Graceful shutdown
// ─────────────────────────────────────────────────────────────────────
process.on("SIGINT", () => {
  process.stdout.write("\n")
  process.exit(0)
})

main().catch((e) => {
  console.error("\n✗ Failed:", e?.message ?? e)
  if (process.env.DEBUG) console.error(e?.stack)
  process.exit(1)
})