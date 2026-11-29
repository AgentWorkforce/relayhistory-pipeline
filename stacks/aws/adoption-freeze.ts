import { statSync } from "node:fs";

const marker = new URL("../../deploy/freeze/sessions-prod", import.meta.url);

export function assertStageUnfrozen(stage: string | undefined): void {
  if (stage !== "aws-sessions-prod") return;
  // Only absence lifts the freeze. Permission and other I/O errors propagate.
  if (statSync(marker, { throwIfNoEntry: false })) {
    throw new Error("aws-sessions-prod is frozen for hosted adoption (infra#581; deploy/freeze/sessions-prod)");
  }
}
