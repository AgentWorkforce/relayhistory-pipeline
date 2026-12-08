-- Owner-only, parameterized, never a service RPC. No real database action is authorized.
-- $1 attestation: every bob-costas and referee replica runs the qualified services image, the summary
--    privilege cutover (96bulls 0007) is applied, and SESSION_ERASE_UNVERIFIED_OUTCOME=1 is set on ingest.
-- $2 SHA-256 (hex) of the signed attestation record; $3 SHA-256 (hex) of the eraser role ARN in use.
-- One way: the install never returns to preexisting. Refused once any erasure receipt exists (any status):
-- select the transition before the first erase. Every later receipt is legacy_unverified: it ends at most
-- erased_unverified (legacy residual unverified), never completed. Needs Khaliq's explicit approval on a
-- real database. Run in its own READ COMMITTED transaction.
SELECT sessions.operator_erase_select_worker_transition_v1($1::boolean, $2::text, $3::text) AS result;
