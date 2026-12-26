package worker

import (
	"context"
	"crypto/rand"
	"errors"
	"net/http"
	"time"

	"go.durable-workflow.com/sdk/internal/transport"
)

// pollRequest identifies one task family's current poll. Native answers a
// poll that repeats an ID with the task it leased to the first one, so a task
// whose answer was lost isn't held until its lease ends. Each family has one
// poll open at a time, and its slot guards the value.
type pollRequest struct {
	id string
}

// current returns the ID to send, a new one unless the last poll must repeat.
func (poll *pollRequest) current() string {
	if poll.id == "" {
		poll.id = "go-poll-" + rand.Text()
	}
	return poll.id
}

// staleRegistration is the status of a poll that the Server answers without
// looking for a task, because it hasn't heard from the worker for a while. A
// heartbeat makes the registration valid again.
const staleRegistration = "stale_worker_registration"

// stalePollDelay passes before the next poll after that answer. Tests shorten it.
var stalePollDelay = time.Second

func waitWhileStale(ctx context.Context, status string) {
	if status != staleRegistration {
		return
	}
	select {
	case <-time.After(stalePollDelay):
	case <-ctx.Done():
	}
}

// expiredTask refuses a repeated poll: the Server had leased a task to it, the
// answer got lost, and the task isn't this worker's any more. The next poll has
// a new ID.
const expiredTask = "poll_cached_task_expired"

// answered keeps the ID for the next poll only when the Server may have
// leased a task that this worker didn't receive.
func (poll *pollRequest) answered(err error, status string) {
	if err == nil && status == staleRegistration {
		return // A task that the Server leased to an earlier poll with this ID still waits.
	}
	var failed *transport.Error
	if errors.As(err, &failed) && (failed.StatusCode == 0 || failed.StatusCode == http.StatusTooManyRequests ||
		failed.StatusCode >= http.StatusInternalServerError || failed.Code == "response_read_failed") {
		return
	}
	poll.id = ""
}
