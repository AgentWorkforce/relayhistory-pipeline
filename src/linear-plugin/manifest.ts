import { createPublicKey, verify } from "node:crypto";
import manifest from "./manifest.json";
import template from "./team-template.json";
import signature from "./signature.json";

const PUBLIC_KEY = "MCowBQYDK2VwAyEAPhUIpWH2oTU85VCNXBkT2ID/I7szpwt9xLiq2k6tYLU=";

export function verifyLinearBundle(
  manifestValue: unknown = manifest, templateValue: unknown = template, signatureValue = signature.signature,
): boolean {
  try {
    const key = createPublicKey({ key: Buffer.from(PUBLIC_KEY, "base64"), type: "spki", format: "der" });
    return verify(null, Buffer.from(JSON.stringify([manifestValue, templateValue])), key, Buffer.from(signatureValue, "base64"));
  } catch {
    return false;
  }
}
