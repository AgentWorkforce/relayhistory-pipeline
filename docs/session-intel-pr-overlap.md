# Pull-request overlap detector (shadow mode)

Warns when a newly opened pull request collides with one that is already open: the same work twice, one making the other obsolete, or incompatible intents. This is **shadow mode**: it records what it would have said and tells nobody.

Code: `src/session-intel/pr-overlap/`. Tests: `src/session-intel/__tests__/pr-overlap.test.ts`. It shares nothing with the shipped detector ([coordination-overlap-detection.md](coordination-overlap-detection.md)) and no runtime imports it.

## How it decides

1. **Score** (`score.ts`). The new pull request is compared with every one still open: the cosine of their titles, plus that of their descriptions, plus the weighted overlap of their changed files, each weighted by rarity in the repository. A pair where the later one already names the earlier is skipped. At 0.975 or more the best pair is a candidate.
2. **Judge** (`judge.ts`). An outside command reads the two pull requests as JSON data and answers one probability. At 0.5 or more it would warn. No answer, or an unusable one, is recorded as unjudged, never as "no". The command runs without a shell. Give it no tools and no credentials it doesn't need: it reads text anyone who can open a pull request wrote.

## Running it

    bun run src/session-intel/pr-overlap/cli.ts pass --repo <owner/name>[,...] --out <private dir> [--judge <command> --judge-arg <arg> ...]
    bun run src/session-intel/pr-overlap/cli.ts report --out <private dir>

A pass uses the operator's own `gh` login, reads pull request lists only, appends to a private log outside this repository and exits. The first pass for a repository only records the start, so nothing from before it is ever scored. One seen more than 30 minutes after opening is logged `late`, and one whose file list is incomplete `partial`; neither is scored. With `--judge`, candidates' titles, descriptions and file names go to that command.

Running it on a schedule is an operator decision and needs its own approval.

## Evidence and limits

Replayed over 5,824 past pull requests with dated text and commits, development split only, held-out pairs dropped unscored:

- 291 candidates, 67 kept by the judge. A separate blind AI judge, shown the outcomes, called 56 of the 67 collisions.
- A person reviewed 20 of the 67 blind: 12 confirmed, 8 unsure, 0 rejected, and said they were not confident about most of them. Pull requests alone often don't show whether work was planned, so neither this nor the AI figure is a precision to quote.
- 15 of the 40 labelled pull-request collisions were found.

The two AI judges are one kind of model. The cutoffs were chosen on this data, so none of this is a held-out result; shadow mode exists to collect one. The replay saw files by commit date, and a live pass sees them as listed up to 30 minutes after opening. A live pass also learns rarity from the last 300 pull requests of each repository, not its whole history, so scores near the cutoff can differ. It can't see work before a pull request exists.

## At the request (shadow, does not pass yet)

`request.ts` checks a work request (a person's prompt or a lead agent's brief) the moment a session receives it, against pull requests still open in the repository. Words are weighted by rarity across earlier pull requests and requests. At 0.15 or more the best open pull request goes to the same kind of judge. Other sessions' recent requests are recorded as `peer` but never alarm. `cli.ts request` replays injected events (one JSON object a line, `kind` `pr` or `request`) and reads nothing from the network.

Development replay (one repository, 4,117 sampled requests; the cutoff was chosen on this same data):

- 2.8 alarms per 100 requests. Matching requests against other sessions' requests flagged about half of all requests, because a lead sends one brief to several agents, so that channel was turned off.
- Of 16 known collisions whose request was recovered from a transcript, 5 pointed at the right earlier pull request, a median of about a quarter of an hour before the second one opened.
- A blind AI judge, shown outcomes, found none of 40 sampled alarms to be a collision (0-9%). Most were requests to review, rebase, monitor or fix that very pull request without naming it. The as-of judge kept 6 of the 40, none real.

So request-time matching on words alone does not separate a collision from work on the same pull request. It needs to know which pull requests the session is already working on before it can warn.
