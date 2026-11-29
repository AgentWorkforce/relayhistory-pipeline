/**
 * The org admission hold's production fan-out proof, restricted design R (docs/design/fanout-proof.md section 8.2,
 * accepted at bc830bae). It plugs into hold-lifecycle's `fanoutProof(org, q)`: `q` is the INSTALL transaction's own
 * query function, called after `_install` under the org key EXCLUSIVE, so the read sees exactly the state the key
 * serializes. The SQL lives in supabase/proposals/fanout-proof-r (a placeholder: no slot is assigned).
 *
 * True only when sessions.ingest_fanout_r_proven(org) returns exactly one row whose value is boolean true. Anything
 * else (no row, NULL, a non-boolean, more rows, or an error) is not a proof: errors propagate to the installer,
 * which refuses and rolls back.
 */
export type FanoutRows = ReadonlyArray<Record<string, unknown>>;
export type FanoutQuery = (text: string, params: readonly unknown[]) => Promise<FanoutRows>;

export const FANOUT_R_PROVEN_SQL = "SELECT sessions.ingest_fanout_r_proven($1::text) AS proven";

export async function fanoutProofR(org: string, q: FanoutQuery): Promise<boolean> {
  if (typeof org !== "string" || org.length === 0) return false;
  const rows = await q(FANOUT_R_PROVEN_SQL, [org]);
  return rows.length === 1 && rows[0]!.proven === true;
}
