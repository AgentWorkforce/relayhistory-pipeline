/**
 * Read-only qualification of RETIRED publication generations that have no birth origin row (pre-174329; M1,
 * relayhistory-pipeline#617). Decision (Skip, 2026-12-06, option a): unbound generations are reported unqualifiable and
 * their bytes are PRESERVED; nothing here deletes, leases, backfills an origin or infers one.
 *
 * The one independent historical binding: Azure generations prepared between 174328 and 174329. 174328's prepare wrote
 * each image's target_namespace_sha256 from the PROCESS-configured namespace (the 174328 canonical digest over account,
 * container, normalized endpoint and key root), never from request data. For such a generation:
 *
 *   qualified                 every image carries target_namespace_sha256 equal to the configured namespace digest
 *   unqualifiable_missing     at least one image has no digest (pre-174328 or S3/GCS-shaped prepare)
 *   unqualifiable_no_images   no image row at all (an imageless builder): no binding exists
 *   refused_mismatch          at least one image names ANOTHER namespace (same container name, other account or
 *                             endpoint); outranks everything else, so a mixed generation is never qualified
 *
 * Scope: only generations whose stored target (bucket = container, region, key_root) equals the configured target, that
 * are retired, have no live head and have no origin row. S3/GCS generations without an origin row recorded no endpoint
 * or account and are always unqualifiable (`unqualifiable_unbound_provider`): pass provider "s3"/"gcs" to list them.
 * A "qualified" verdict is evidence for a future, separately reviewed erase path; it authorizes nothing by itself.
 */
export type LegacyQualification =
  | "qualified" | "unqualifiable_missing" | "unqualifiable_no_images" | "refused_mismatch" | "unqualifiable_unbound_provider";

export interface LegacyGenerationVerdict {
  generation: string;
  verdict: LegacyQualification;
  images: number;
  boundImages: number;
}

export interface LegacyQualificationTarget {
  provider: "azure" | "s3" | "gcs";
  bucket: string;
  region: string;
  keyRoot: string;
  /** Azure only: the process-configured 174328 namespace digest (azureStorageNamespace(...).storageNamespaceSha256). */
  namespaceSha256?: string;
}

export type ReadOnlyQuery = (text: string, params: unknown[]) => Promise<{ rows: Record<string, unknown>[] }>;

const HEX = /^[a-f0-9]{64}$/;

/** Read-only: one SELECT (run it inside a READ ONLY transaction as the owner). Never writes. */
export const LEGACY_QUALIFICATION_SQL = `
SELECT g.generation::text AS generation,
       count(i.attempt_token)::int AS images,
       count(*) FILTER (WHERE i.target_namespace_sha256 = $4)::int AS bound,
       count(*) FILTER (WHERE i.attempt_token IS NOT NULL AND i.target_namespace_sha256 IS NULL)::int AS missing,
       count(*) FILTER (WHERE i.target_namespace_sha256 IS NOT NULL AND i.target_namespace_sha256 IS DISTINCT FROM $4)::int AS mismatched
  FROM sessions.ingest_publication_generations g
  LEFT JOIN sessions.ingest_publication_images i ON i.generation = g.generation
 WHERE g.state = 'retired'
   AND g.target_bucket = $1 AND g.target_region = $2 AND g.key_root = $3
   AND NOT EXISTS (SELECT 1 FROM sessions.ingest_publication_generation_origins z WHERE z.generation = g.generation)
   AND NOT EXISTS (SELECT 1 FROM sessions.ingest_publication_heads h WHERE h.generation = g.generation AND h.state = 'live')
 GROUP BY g.generation
 ORDER BY g.generation`;

export async function qualifyLegacyPublicationGenerations(query: ReadOnlyQuery, target: LegacyQualificationTarget): Promise<LegacyGenerationVerdict[]> {
  if (target.provider === "azure" && !HEX.test(target.namespaceSha256 ?? ""))
    throw Object.assign(new Error("legacy_qualification_namespace_required"), { code: "legacy_qualification_namespace_required" });
  // S3/GCS: a digest that no image can carry, so every row lands in missing/no_images and is reported unbound.
  const digest = target.provider === "azure" ? target.namespaceSha256! : "";
  const { rows } = await query(LEGACY_QUALIFICATION_SQL, [target.bucket, target.region, target.keyRoot, digest]);
  return rows.map((r) => {
    const images = Number(r.images), bound = Number(r.bound), missing = Number(r.missing), mismatched = Number(r.mismatched);
    const verdict: LegacyQualification =
      target.provider !== "azure" ? "unqualifiable_unbound_provider"
      : mismatched > 0 ? "refused_mismatch"
      : images === 0 ? "unqualifiable_no_images"
      : missing > 0 ? "unqualifiable_missing"
      : bound === images ? "qualified"
      : "unqualifiable_missing";
    return { generation: String(r.generation), verdict, images, boundImages: bound };
  });
}
