import { Rpc } from "@opencode/plugin/rpc"
import { z } from "zod"

export const ParasiteRpc = Rpc.define({
  id: "parasite",
  methods: {
    spawn: {
      input: z.object({
        prompt: z.string(),
        model: z.string().optional(),
        agent: z.string().optional(),
        parentID: z.string().optional(),
      }),
      output: z.object({ sessionID: z.string() }),
    },
    status: {
      input: z.object({ sessionID: z.string() }),
      output: z.object({
        state: z.string(),
        model: z.string().optional(),
        title: z.string().optional(),
      }),
    },
    collect: {
      input: z.object({ sessionID: z.string() }),
      output: z.object({ text: z.string() }),
    },
    list: {
      input: z.object({}),
      output: z.object({
        sessions: z.array(
          z.object({
            id: z.string(),
            title: z.string().optional(),
            parentID: z.string().optional(),
          }),
        ),
      }),
    },
  },
  events: {
    spawned: {
      schema: z.object({
        sessionID: z.string(),
        parentID: z.string().optional(),
      }),
    },
    finished: {
      schema: z.object({
        sessionID: z.string(),
        ok: z.boolean(),
      }),
    },
  },
})