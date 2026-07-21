package failinglocalactivity

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/testsuite"
)

func Test_Workflow(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	// Register the real activity implementations. The flaky local activity times
	// out on its first RequiredAttempts executions; the workflow reschedules it
	// after a 5 second timer each time until it succeeds on the next attempt.
	env.RegisterActivity(&Activities{})

	env.ExecuteWorkflow(Workflow, "Temporal")

	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())

	var result string
	require.NoError(t, env.GetWorkflowResult(&result))
	require.Contains(t, result, "Hello, Temporal!")
	require.Contains(t, result, "processed 4 records")
	require.Contains(t, result, "succeeded on attempt 51")
}

func Test_FlakyLocalActivity_FailsOnFirstAttempt(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestActivityEnvironment()
	env.RegisterActivity(&Activities{})

	var a *Activities

	// Attempt 1 is within the failing range. With no StartToCloseTimeout enforced
	// by the test environment, the activity falls back to a retryable
	// ApplicationError. The reschedule-until-success behavior is exercised by
	// Test_Workflow.
	_, err := env.ExecuteLocalActivity(a.FlakyLocalActivity, 1)
	require.Error(t, err)
	require.Contains(t, err.Error(), "intentional failure")
}
