/**
 * The overlap judge through the pipeline's existing OpenAI Responses transport (session-brief), with the same
 * OPENAI_API_KEY the briefs use. Any provider error, timeout or unparseable answer is `null`: no warning.
 */
import type { AnalysisModelTransport, ModelTransportRequest } from "../../session-brief/engine/model.ts";
import { parseVerdict, type Verdict } from "./judge.ts";

/** Best on the 291 backtest candidates: at p ≥ 0.9 it kept 68, about 75% real (64–84%). */
export const JUDGE_MODEL = "gpt-5.6-luna";
export const JUDGE_TIMEOUT_MS = 60_000;
const INSTRUCTIONS = "You judge whether two pull requests collide. Answer only with the JSON object the input asks for.";
const SCHEMA = {
  type: "object", additionalProperties: false, required: ["p", "why"],
  properties: { p: { type: "number", minimum: 0, maximum: 1 }, why: { type: "string", maxLength: 300 } },
};

export function modelJudge(transport: AnalysisModelTransport, model = JUDGE_MODEL): (text: string) => Promise<Verdict | null> {
  return async (text) => {
    const request = { model, instructions: INSTRUCTIONS, input: text, schemaName: "pr_overlap_verdict", schema: SCHEMA, timeoutMs: JUDGE_TIMEOUT_MS, store: false };
    try {
      const res = await transport.complete(request as unknown as ModelTransportRequest);
      return parseVerdict(res.outputText);
    } catch { return null; }
  };
}
