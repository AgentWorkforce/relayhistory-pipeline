import type { SqlExecutor } from "@rhc/lib/pipeline/queue.ts";
import type { AnalysisJob, AnalysisJobOutput } from "../session-analysis/processor.ts";
import { completionEvidence } from "./matcher.ts";

export const linearPluginEnabled = (env: NodeJS.ProcessEnv) => env.PIPELINE_PLUGIN_LINEAR_ENABLED === "true";

export function linearCompletionHook(db: SqlExecutor, counts: Record<string, number>) {
  const count = (key: string) => { counts[key] = (counts[key] ?? 0) + 1; };
  return async (job: AnalysisJob, output: AnalysisJobOutput): Promise<void> => {
    try {
      const snapshot = output.result.analysis;
      if (snapshot.sessionId !== job.sessionId || snapshot.source !== output.harness)
        throw new Error("linear_plugin_session_mismatch");
      const { keys, pulls } = completionEvidence(snapshot, output.harness, job.sessionId);
      const { rows } = await db.query<{ queued: boolean }>(
        "SELECT sessions.linear_plugin_enqueue_v1($1, $2, $3) AS queued", [job.id, keys, pulls],
      );
      if (rows[0]?.queued === true) count("linear_plugin_queued");
    } catch {
      count("linear_plugin_enqueue_failed");
    }
  };
}
