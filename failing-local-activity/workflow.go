package failinglocalactivity

import (
	"fmt"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// Workflow demonstrates a few common building blocks in one place:
//
//  1. Simple activities (Greet and Echo) executed sequentially.
//  2. Fan-out / fan-in over "asynchronous" data: several ProcessRecord
//     activities are started concurrently and their results collected.
//  3. An intentionally flaky local activity that fails RequiredAttempts times
//     before succeeding, driven entirely by its retry policy.
func Workflow(ctx workflow.Context, name string) (string, error) {
	logger := workflow.GetLogger(ctx)
	logger.Info("FailingLocalActivity workflow started", "name", name)

	ao := workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
	}
	ctx = workflow.WithActivityOptions(ctx, ao)

	var a *Activities

	// 1. Simple activities executed one after another.
	var greeting string
	if err := workflow.ExecuteActivity(ctx, a.Greet, name).Get(ctx, &greeting); err != nil {
		logger.Error("Greet activity failed", "error", err)
		return "", err
	}

	var echoed string
	if err := workflow.ExecuteActivity(ctx, a.Echo, greeting).Get(ctx, &echoed); err != nil {
		logger.Error("Echo activity failed", "error", err)
		return "", err
	}

	// 2. Process some fake asynchronous data. Each record is handed to its own
	// activity execution; the futures are started up front so the activities
	// run concurrently, then gathered in order to build a deterministic result.
	records := []string{"alpha", "beta", "gamma", "delta"}
	futures := make([]workflow.Future, len(records))
	for i, record := range records {
		futures[i] = workflow.ExecuteActivity(ctx, a.ProcessRecord, record)
	}

	processed := make([]string, len(records))
	for i, future := range futures {
		if err := future.Get(ctx, &processed[i]); err != nil {
			logger.Error("ProcessRecord activity failed", "record", records[i], "error", err)
			return "", err
		}
	}
	logger.Info("Processed asynchronous data", "results", processed)

	// 3. Run the intentionally failing local activity. The retry policy allows
	// enough attempts for it to eventually succeed. Local activities retry
	// in-process, so keep the intervals small to stay within the workflow task
	// timeout.
	lao := workflow.LocalActivityOptions{
		StartToCloseTimeout: 5 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    10 * time.Millisecond,
			BackoffCoefficient: 1.2,
			MaximumInterval:    5 * time.Second,
			// One more than RequiredAttempts so the succeeding attempt is allowed.
			MaximumAttempts: RequiredAttempts + 1,
		},
	}
	localCtx := workflow.WithLocalActivityOptions(ctx, lao)

	var flakyResult string
	if err := workflow.ExecuteLocalActivity(localCtx, a.FlakyLocalActivity).Get(localCtx, &flakyResult); err != nil {
		logger.Error("FlakyLocalActivity failed", "error", err)
		return "", err
	}
	logger.Info("FlakyLocalActivity result", "result", flakyResult)

	result := fmt.Sprintf("%s | processed %d records | %s", echoed, len(processed), flakyResult)
	logger.Info("FailingLocalActivity workflow completed", "result", result)
	return result, nil
}
