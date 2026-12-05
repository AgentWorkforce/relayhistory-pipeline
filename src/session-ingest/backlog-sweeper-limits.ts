/**
 * The sweeper-pass verifier's freshness policy (sweeper-pass-verify.ts), in a module that imports nothing. It is the
 * verifier's own fixed bound: no input can change it, and it is NOT the marker's (fence-authority-marker.ts takes its
 * sweeper bound, rearmMaxAgeMs, from its protected execute evidence; freshSweeperPass itself caps any window at
 * REARM_RECEIPT_MAX_AGE_LIMIT_MS, seven days).
 */

/** A sweeper pass older than this is not "live" to the verifier: six hours. */
export const BACKLOG_OPS_SWEEPER_PASS_MAX_AGE_MS = 6 * 60 * 60 * 1000;
