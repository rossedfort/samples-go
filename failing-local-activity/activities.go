package failinglocalactivity

import (
	"context"
	"fmt"
	"strings"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
)

// RequiredAttempts is the number of attempts the flaky local activity must go
// through before it finally succeeds. Attempts 1..RequiredAttempts fail, and
// the attempt after that succeeds. With RequiredAttempts = 50 the activity
// retries 50 times before succeeding on attempt 51.
const RequiredAttempts = 25

// Activities groups the sample's activity implementations. Using a struct makes
// it easy to inject dependencies (clients, config, etc.) at worker start-up.
type Activities struct{}

// Greet is a simple activity that builds a greeting for the given name.
func (a *Activities) Greet(ctx context.Context, name string) (string, error) {
	activity.GetLogger(ctx).Info("Greet activity", "name", name)
	return fmt.Sprintf("Hello, %s!", name), nil
}

// Echo is a simple activity that echoes its input back to the caller.
func (a *Activities) Echo(ctx context.Context, message string) (string, error) {
	activity.GetLogger(ctx).Info("Echo activity", "message", message)
	return message, nil
}

// ProcessRecord simulates processing a single unit of "asynchronous" data.
// In a real application this might call an external API or run a computation;
// here it simply upper-cases the record so the sample stays self-contained.
func (a *Activities) ProcessRecord(ctx context.Context, record string) (string, error) {
	activity.GetLogger(ctx).Info("ProcessRecord activity", "record", record)
	return strings.ToUpper(record), nil
}

// FlakyLocalActivity intentionally fails on its first RequiredAttempts attempts
// and succeeds afterwards. It uses activity.GetInfo to read the current attempt
// number, which the server increments on every retry, so the activity can
// deterministically decide when to stop failing.
//
// Returning a plain error lets Temporal apply the configured retry policy. The
// error is wrapped in a retryable ApplicationError to make the intent explicit.
func (a *Activities) FlakyLocalActivity(ctx context.Context) (string, error) {
	attempt := activity.GetInfo(ctx).Attempt
	logger := activity.GetLogger(ctx)

	if int(attempt) <= RequiredAttempts {
		logger.Warn("FlakyLocalActivity failing on purpose", "attempt", attempt, "requiredAttempts", RequiredAttempts)
		return "", temporal.NewApplicationError(
			fmt.Sprintf("intentional failure on attempt %d of %d", attempt, RequiredAttempts),
			"FlakyError",
		)
	}

	logger.Info("FlakyLocalActivity finally succeeded", "attempt", attempt)
	return fmt.Sprintf("succeeded after %d retries", RequiredAttempts), nil
}
