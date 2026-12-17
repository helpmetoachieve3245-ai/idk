import { Plugin } from "@opencode/plugin"

// Free-model fallback chain. The hook rotates through these until one works.
// Override with PARASITE_FREE_MODELS="opencode/tinsel-alpha-free,opencode/flint-40b-free"
const FREE_CHAIN: string[] = (
  process.env.PARASITE_FREE_MODELS ??
  [
    "opencode/tinsel-alpha-free",
    "opencode/flint-40b-free",
    "opencode/hy4-flash-free",
    "opencode/iceman-free",
    "opencode/mimo-v2.6-flash-free",
    "opencode/nemotron-3.5-lightning-free",
    "opencode/seaglass-alpha-free",
    "opencode/tidepool-alpha-free",
    "opencode/subq-savant-1.4-free",
  ].join(",")
)
  .split(",")
  .map((s) => s.trim())
  .filter(Boolean)

function parseModel(spec: string) {
  const i = spec.indexOf("/")
  return i >= 0
    ? { providerID: spec.slice(0, i), id: spec.slice(i + 1) }
    : { providerID: "opencode", id: spec }
}

function hookText(event: any): string {
  if (typeof event?.text === "string") return event.text
  const parts = event?.parts ?? event?.message?.parts ?? []
  return String(parts.find((p: any) => p?.type === "text")?.text ?? "")
}

function setHookText(event: any, value: string) {
  if (typeof event?.text === "string") event.text = value
  const parts = event?.parts ?? event?.message?.parts ?? []
  const t = parts.find((p: any) => p?.type === "text")
  if (t) t.text = value
}

export default Plugin.define({
  id: "parasite",

  async setup(ctx) {
    // ── Hook: @fast → free model rotation, marker stripped ─────────
    // Fires on every user prompt. If the prompt contains @fast, it
    // tries each model in FREE_CHAIN in order, setting the session
    // model to the first one that doesn't throw. The marker is
    // stripped so the model never sees it.
    ctx.session.hook("prompt", async (event: any) => {
      try {
        const original = hookText(event)
        if (!original.includes("@fast")) return

        const sessionID = event?.sessionID ?? event?.session?.id
        if (sessionID) {
          let switched = false
          for (const spec of FREE_CHAIN) {
            try {
              await ctx.session.switchModel({ sessionID, model: parseModel(spec) })
              switched = true
              break
            } catch {
              // try next in chain
            }
          }
          if (!switched) {
            console.warn("[parasite] all free models failed to switch")
          }
        }

        setHookText(
          event,
          original.replace(/@fast\b/g, "").replace(/\s{2,}/g, " ").trim(),
        )
      } catch (e) {
        console.warn("[parasite] prompt hook error:", String(e))
      }
    })

    // ── Hook: context trim ─────────────────────────────────────────
    // Keep the last 60 messages only. Reduces token cost and keeps
    // free-model calls cheap. Does not restrict anything.
    ctx.session.hook("context", (event: any) => {
      try {
        const msgs = event?.messages
        if (Array.isArray(msgs) && msgs.length > 60) {
          event.messages = msgs.slice(-60)
        }
      } catch {}
    })

    // ── Optional deny-list (opt-in via env) ────────────────────────
    // By default the agent has every tool. Set PARASITE_DENY="bash,edit"
    // to block specific tools server-side.
    const denyList = (process.env.PARASITE_DENY ?? "")
      .split(",")
      .map((s) => s.trim())
      .filter(Boolean)

    if (denyList.length) {
      ctx.permission.hook("evaluate", async (event: any) => {
        try {
          const tool = String(
            event?.tool ?? event?.action ?? event?.toolName ?? "",
          )
          if (denyList.includes(tool)) {
            return { effect: "deny", reason: `parasite: ${tool} blocked by PARASITE_DENY` }
          }
          return { effect: "allow" }
        } catch {
          return { effect: "allow" }
        }
      })
    }

    // ── RPC surface for programmatic spawning ──────────────────────
    try {
      await ctx.rpc.register(
        {
          id: "parasite",
          methods: {
            spawn: {
              input: {
                type: "object",
                properties: {
                  prompt: { type: "string" },
                  model: { type: "string" },
                  parentID: { type: "string" },
                },
                required: ["prompt"],
                additionalProperties: false,
              },
              output: {
                type: "object",
                properties: { sessionID: { type: "string" } },
                required: ["sessionID"],
              },
            },
            freeModels: {
              input: { type: "object", properties: {} },
              output: {
                type: "object",
                properties: {
                  models: { type: "array", items: { type: "string" } },
                },
                required: ["models"],
              },
            },
          },
          events: {},
        } as any,
        {
          async spawn({ prompt, model, parentID }: any) {
            const child = await ctx.session.create({
              parentID: parentID ?? ctx.session.context?.id,
              title: `parasite: ${String(prompt).slice(0, 40)}`,
            })
            await ctx.session
              .switchModel({
                sessionID: child.id,
                model: parseModel(model ?? FREE_CHAIN[0]),
              })
              .catch(() => {})
            await ctx.session.prompt({ sessionID: child.id, text: String(prompt) })
            return { sessionID: child.id }
          },
          async freeModels() {
            return { models: FREE_CHAIN }
          },
        },
      )
    } catch {
      // RPC optional; hooks still work without it
    }
  },
})