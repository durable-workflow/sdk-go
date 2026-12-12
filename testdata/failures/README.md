# Application failure fixtures

The fixture is copied from the [shared failure envelope with nested classification](https://github.com/durable-workflow/.github/blob/031a06233608c2ed49200d9b29771eecc1ab68c8/conformance/failures/failure-envelope-v1.json).
The Go tests exercise the application cases through the remote activity
report mapping. The SDK worker's runtime and shutdown cases are tracked in
[SDK #7](https://github.com/durable-workflow/sdk-go/issues/7).

`activity-failure-causes-v1.json` is a byte copy of the [shared two-cause fixture](https://github.com/durable-workflow/.github/blob/3da54cf64995c29c3903682c90f3e844ccad1f98/conformance/failures/activity-failure-causes-v1.json)
for the portable activity failure cause chain
([Server #1477](https://github.com/durable-workflow/server/issues/1477)). Its
two causes encode to 173 bytes of compact JSON.

`native-activity-causes-envelope.json` is the unsigned portable history
envelope that Native, built from server main `1fe9cad81` with
`DW_ACTIVITY_FAILURE_CAUSES_ENABLED=true`, exported for the shared two-cause
fixture with the Go adapter in `scripts/conformance/activity_failure_causes`
as both producer and reader. The worker test replays it and refuses it once a
cause string changes.
