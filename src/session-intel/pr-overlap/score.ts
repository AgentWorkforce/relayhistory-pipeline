/**
 * Pull-request overlap scorer (docs/session-intel-pr-overlap.md). When a pull request opens, it is compared with every
 * other one still open in its repository, by title, description and changed files, each weighted by rarity. Pure: no
 * I/O, clock or model. The caller supplies only what was visible at that moment.
 */
export interface PrView { number: number; title: string; body: string; files: string[] }
export interface Scored { number: number; score: number; title: number; body: number; files: number; shared: string[] }

/** Score at and above which a pair goes to the judge: the backtest's point at five candidates per hundred PRs. */
export const CANDIDATE_CUTOFF = 0.975;
const BODY_TOKENS = 400;
const STOP = new Set("the a an and or of to in for on with is are was be by this that it from as at not no test tests summary validation fix feat chore add use run code main pr github com https agentworkforce npm".split(" "));
const NOISE = /(^|\/)(package-lock\.json|bun\.lock|CHANGELOG\.md)$/u;

export const tokens = (s: string): string[] => (s.replace(/([a-z])([A-Z])/gu, "$1 $2").toLowerCase().match(/[a-z][a-z0-9_]{2,}/gu) ?? []).filter((w) => !STOP.has(w));
export const filesOf = (p: PrView): Set<string> => new Set(p.files.filter((f) => !NOISE.test(f)));
/** The later author already names the earlier pull request: they know, so there is nothing to warn about. */
export const names = (b: PrView, a: number): boolean => new RegExp(`#${a}\\b`, "u").test(b.title + b.body) || b.body.includes(`/pull/${a}`);

/** How common each word and file is in one repository's earlier pull requests. */
export class Rarity {
  private readonly words = new Map<string, number>();
  private readonly paths = new Map<string, number>();
  private n = 0;
  add(p: PrView): void {
    this.count([...tokens(p.title), ...tokens(p.body).slice(0, BODY_TOKENS)]);
    for (const f of filesOf(p)) this.paths.set(f, (this.paths.get(f) ?? 0) + 1);
    this.n++;
  }
  /** A work request counts as one more document, so words common in requests (not in pull requests) weigh little. */
  addText(text: string): void { this.count(tokens(text).slice(0, BODY_TOKENS)); this.n++; }
  private count(words: string[]): void { for (const w of new Set(words)) this.words.set(w, (this.words.get(w) ?? 0) + 1); }
  word(w: string): number { return Math.log((this.n + 1) / ((this.words.get(w) ?? 0) + 1)) + 0.1; }
  path(f: string): number { return Math.log((this.n + 1) / ((this.paths.get(f) ?? 0) + 1)) + 0.1; }
}

export function vector(words: string[], rarity: Rarity): Map<string, number> {
  const counts = new Map<string, number>();
  for (const w of words) counts.set(w, (counts.get(w) ?? 0) + 1);
  return new Map([...counts].map(([w, c]) => [w, (1 + Math.log(c)) * rarity.word(w)]));
}
export function cosine(x: Map<string, number>, y: Map<string, number>): number {
  let dot = 0, xx = 0, yy = 0;
  for (const [w, v] of x) { xx += v * v; dot += v * (y.get(w) ?? 0); }
  for (const v of y.values()) yy += v * v;
  return xx && yy ? dot / Math.sqrt(xx * yy) : 0;
}

/** The open pull request most like `b`, or null when there is none to compare (or `b` already names each one). */
export function best(b: PrView, open: Iterable<PrView>, rarity: Rarity): Scored | null {
  const title = vector([...new Set(tokens(b.title))], rarity), body = vector(tokens(b.body).slice(0, BODY_TOKENS), rarity), files = filesOf(b);
  let top: Scored | null = null;
  for (const a of open) {
    if (a.number === b.number || names(b, a.number)) continue;
    const af = filesOf(a), shared = [...files].filter((f) => af.has(f));
    const weigh = (fs: Iterable<string>) => { let s = 0; for (const f of fs) s += rarity.path(f); return s; };
    const union = weigh(new Set([...files, ...af]));
    const t = cosine(title, vector([...new Set(tokens(a.title))], rarity)), d = cosine(body, vector(tokens(a.body).slice(0, BODY_TOKENS), rarity)), f = union ? weigh(shared) / union : 0;
    if (!top || t + d + f > top.score) top = { number: a.number, score: t + d + f, title: t, body: d, files: f, shared };
  }
  return top;
}
