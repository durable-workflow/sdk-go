# Native history export

`native-3.33.2-activity-timer-export.json` is the unmodified HTTP response
from Native's `/api/workflows/{workflow_id}/runs/{run_id}/history/export`
for an isolated synthetic run.

- Native 3.33.2 published OCI index
  `sha256:80d675ac565658b2c1ea823151186cdf8a78479517fa2d54ab6f981fda1a1c95`
- Native control-plane version 2, worker protocol 1.20
- Go worker from reviewed SDK head `4e410f685d354b62e1692a197f3b4f0eb01fbb3c`
- Export SHA-256 `75a2aa588a3bc2cd343ccf964684b55868c6d838907f045b6be18c5637120604`

The `fixture.timer` workflow calls `fixture.echo` with a map containing
keys `"0"` and `"1"`, sleeps for one second, and returns the echoed map
along with the workflow clock readings before the activity and after the timer.
The export records a single activity, a single timer, and completion.

## Workflow task turns

`workflow-task-turn-v1-vectors.json` copies Workflow's
[merged vectors](https://github.com/durable-workflow/workflow/blob/f19cf62f5a46670f5efb4adadd5d91e085db28a8/resources/protocol/workflow-task-turn-v1-vectors.json).
The SHA-256 is `aa0270e989c6a5f8ffe638024d6fe6ae04af29d40331d8c05a5687e3caa7707e`.
The normalized replay test groups outcome references by the applying turn
ordinal. The live claim and export adapter depends on the versioned producer.
