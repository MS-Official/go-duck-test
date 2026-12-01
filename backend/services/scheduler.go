package services

import (
	"context"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"go-duck-hybrid-test/cache"
	"go-duck-hybrid-test/config"
	"go-duck-hybrid-test/logger"
)

const (
	// cronLeaseTTL is how long a lease survives without a heartbeat. It also acts
	// as the de-duplication window after a task finishes, so keep it at or above
	// the shortest interval the cron webhook is triggered on.
	cronLeaseTTL = 55 * time.Second

	// cronHeartbeatInterval must be comfortably below cronLeaseTTL so a running
	// task never loses its lease to a missed tick.
	cronHeartbeatInterval = 15 * time.Second

	// cronInflightTTL is the outer bound on how long an abandoned run stays
	// recoverable. It only needs to exceed the gap between two triggers of the
	// same task; the marker is cleared as soon as a run completes cleanly.
	cronInflightTTL = 7 * 24 * time.Hour
)

// cronExtendLeaseScript extends the lease only when the caller still owns it.
// Compare-and-extend matters because a pod that stalled long enough to lose its
// lease must not be able to reclaim time on a lease a successor now holds.
const cronExtendLeaseScript = `
if redis.call("GET", KEYS[1]) == ARGV[1] then
	return redis.call("PEXPIRE", KEYS[1], ARGV[2])
end
return 0
`

// Both keys are namespaced with cache.KeyPrefix. Without it these are global
// Redis keys, so two GO-DUCK services sharing one instance would silently
// suppress each other's schedules whenever they happen to use the same task name.
func cronLockKey(taskName string) string {
	return cache.KeyPrefix + ":cron_lock:" + taskName
}

func cronInflightKey(taskName string) string {
	return cache.KeyPrefix + ":cron_inflight:" + taskName
}

// internalScheduledTasks lists tasks driven by this service's own timer, for
// deployments that do not want to run a Kubernetes CronJob to poke the webhook.
//
// Leave it empty to rely solely on TriggerCronHandler (POST /api/system/cron).
// Both routes are equally supported and share the same locking, so you can use
// either or both without risking a double run.
//
// The ticker fires on EVERY pod simultaneously. That is safe here only because
// dispatch goes through ClaimAndRunTask, which lets exactly one pod win. Never
// call executeScheduledTasks directly from this loop -- doing so bypasses the
// lease and every pod would run the task at once.
var internalScheduledTasks = []string{
	// "example_task",
}

// internalSchedulerInterval is how often this service considers its own tasks.
//
// IMPORTANT -- do not raise this to get an infrequent schedule.
//
// Each pod runs its own ticker, started whenever that pod booted, so the ticks
// are NOT aligned across pods. De-duplication works only while the lease is
// still held: with a 1-minute interval and a 55s lease, a second pod ticking
// mid-cycle finds the lease present and stands down, which is what you want.
//
// Set this to, say, 1 hour and that stops being true -- the lease expires ~55s
// in, and each pod's unaligned tick then wins its own turn. You get one run per
// pod per hour instead of one run per hour.
//
// For anything less frequent than a couple of minutes, pick one of:
//   1. the Kubernetes CronJob webhook (POST /api/system/cron) -- one trigger,
//      wall-clock accurate, no drift; or
//   2. StartInternalCronScheduler below -- real cron expressions, and every pod
//      fires on the same wall-clock instant so the short lease still elects one
//      winner; or
//   3. raise cronLeaseTTL to cover the full interval, so the lease itself
//      suppresses the other pods until the next cycle.
const internalSchedulerInterval = 1 * time.Minute

// StartScheduler starts the background cron / scheduler service.
// This file is generated as a template once and will be preserved on future imports.
func StartScheduler(ctx context.Context) {
	if len(internalScheduledTasks) == 0 {
		logger.Info("Internal scheduler idle (no tasks registered); relying on the /api/system/cron webhook.")
		<-ctx.Done()
		return
	}

	logger.Info("Initializing background scheduler service for %d task(s)...", len(internalScheduledTasks))

	ticker := time.NewTicker(internalSchedulerInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			logger.Info("Stopping background scheduler service...")
			return
		case <-ticker.C:
			for _, taskName := range internalScheduledTasks {
				// Every pod attempts this; the lease guarantees one winner. A
				// task abandoned by a pod that died or was scaled down is
				// recovered here, within one tick, instead of waiting for its
				// next scheduled occurrence.
				if _, err := ClaimAndRunTask(taskName); err != nil {
					logger.Error("Internal scheduler could not claim task %s: %v", taskName, err)
				}
			}
		}
	}
}

/*
// ALTERNATIVE: StartInternalCronScheduler is an example of setting up a robust internal cron
// using "github.com/robfig/cron/v3". 
// To use this, run: go get github.com/robfig/cron/v3 
// Then, rename this function to StartScheduler or call it from main.go.
func StartInternalCronScheduler(ctx context.Context) {
	logger.Info("Initializing internal cron scheduler...")
	
	c := cron.New()

	// Example: Run every night at midnight.
	//
	// This is the right internal option for INFREQUENT schedules. Every pod fires
	// at the same wall-clock instant, so the short lease inside ClaimAndRunTask is
	// enough to pick a single winner. Always dispatch through ClaimAndRunTask --
	// it owns the lease, the heartbeat, and the abandoned-run recovery.
	c.AddFunc("0 0 * * *", func() {
		if _, err := ClaimAndRunTask("nightly_report"); err != nil {
			logger.Error("Internal cron could not claim nightly_report: %v", err)
		}
	})

	c.Start()

	<-ctx.Done()
	c.Stop()
}
*/

// TriggerCronHandler is an API hook (e.g. POST /api/system/cron) for external Kubernetes CronJobs
// to wake up the service. It uses Redis SetNX to ensure only one pod executes the task at a time.
func TriggerCronHandler(c *gin.Context) {
	// Security Check: Verify Cron Token
	expectedToken := config.AppConfig.GoDuck.Security.CronToken
	providedToken := c.GetHeader("X-Cron-Token")
	if expectedToken == "" || providedToken != expectedToken {
		logger.Warn("Unauthorized attempt to trigger cron hook (Invalid X-Cron-Token)")
		c.JSON(http.StatusUnauthorized, gin.H{"error": "Unauthorized cron trigger. Invalid or missing X-Cron-Token header."})
		return
	}

	var payload struct {
		TaskName string `json:"task_name"`
	}
	
	if err := c.ShouldBindJSON(&payload); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid request payload, requires task_name"})
		return
	}

	if payload.TaskName == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "task_name cannot be empty"})
		return
	}

	outcome, err := ClaimAndRunTask(payload.TaskName)
	if err != nil {
		// A lock-backend failure must NOT be reported as a successful skip.
		// Doing that makes every pod stand down while the caller sees 200 OK, so
		// scheduled work silently stops running fleet-wide during a cache blip.
		logger.Error("Cron lock backend unavailable for task %s: %v", payload.TaskName, err)
		c.JSON(http.StatusServiceUnavailable, gin.H{"status": "error", "reason": "lock_backend_unavailable", "task": payload.TaskName})
		return
	}

	switch outcome {
	case TaskSkipped:
		c.JSON(http.StatusOK, gin.H{"status": "skipped", "reason": "lock_acquired_by_other_pod"})
	case TaskRecovered:
		c.JSON(http.StatusOK, gin.H{"status": "accepted_recovery", "task": payload.TaskName})
	default:
		c.JSON(http.StatusOK, gin.H{"status": "accepted", "task": payload.TaskName})
	}
}

// TaskOutcome reports what a claim attempt did.
type TaskOutcome int

const (
	// TaskSkipped means another pod holds the lease; this pod did nothing.
	TaskSkipped TaskOutcome = iota
	// TaskStarted means this pod claimed the task and is running it.
	TaskStarted
	// TaskRecovered means this pod claimed a task that a previous run abandoned.
	TaskRecovered
)

// ClaimAndRunTask tries to take ownership of a task and, if it wins, runs it in
// the background.
//
// This is the single entry point for BOTH trigger styles -- the external
// Kubernetes CronJob webhook and the internal ticker in StartScheduler. Keeping
// one implementation is deliberate: an internal timer fires on every pod at
// once, so a second, unlocked code path would reintroduce exactly the thundering
// herd the lease exists to prevent.
//
// Safe to call from every pod on every tick. At most one pod proceeds.
func ClaimAndRunTask(taskName string) (TaskOutcome, error) {
	if cache.RedisClient == nil {
		logger.Warn("Redis is not configured. Running cron task without distributed lock! (Thundering herd possible)")
		go runScheduledTask(taskName, "", false)
		return TaskStarted, nil
	}

	// Each run gets a unique owner token. Every write to the lease is guarded by
	// this token, so a pod can only ever extend or clear a lease it still holds
	// -- never one that expired and was picked up by a successor.
	owner := uuid.NewString()

	acquired, err := cache.RedisClient.SetNX(context.Background(), cronLockKey(taskName), owner, cronLeaseTTL).Result()
	if err != nil {
		return TaskSkipped, err
	}
	if !acquired {
		logger.Info("Cron task %s is already running in another pod. Skipping.", taskName)
		return TaskSkipped, nil
	}

	// An in-flight marker that outlived its lease means the pod that owned it
	// died before finishing. Only a successful run clears the marker, so finding
	// one here is proof of an abandoned execution rather than a completed one.
	orphaned, existsErr := cache.RedisClient.Exists(context.Background(), cronInflightKey(taskName)).Result()
	isRecovery := existsErr == nil && orphaned > 0
	if isRecovery {
		logger.Warn("Cron task %s was abandoned by a previous run (pod likely died or was scaled down mid-task). Re-running it now.", taskName)
	}

	// Marker is written BEFORE the task starts, so a crash at any point during
	// execution leaves evidence behind for the next trigger to recover.
	if err := cache.RedisClient.Set(context.Background(), cronInflightKey(taskName), owner, cronInflightTTL).Err(); err != nil {
		logger.Error("Failed to record in-flight marker for cron task %s: %v", taskName, err)
	}

	go runScheduledTask(taskName, owner, isRecovery)

	if isRecovery {
		return TaskRecovered, nil
	}
	return TaskStarted, nil
}

// runScheduledTask executes a task while keeping its lease alive, and records
// whether the run actually finished.
//
// The lease is deliberately never released early. Letting it lapse on its own
// preserves the de-duplication window that stops a re-trigger seconds later from
// starting the same work twice. What distinguishes "finished" from "died" is the
// in-flight marker, not the lease.
func runScheduledTask(taskName string, owner string, isRecovery bool) {
	if cache.RedisClient == nil || owner == "" {
		executeScheduledTasks(taskName)
		return
	}

	heartbeatCtx, stopHeartbeat := context.WithCancel(context.Background())
	defer stopHeartbeat()
	go keepCronLeaseAlive(heartbeatCtx, taskName, owner)

	completed := false
	defer func() {
		if r := recover(); r != nil {
			// Leave the in-flight marker in place: a panicking task has not done
			// its work, and the next trigger must treat it as recoverable.
			logger.Error("Cron task %s panicked: %v", taskName, r)
		}
		stopHeartbeat()

		if !completed {
			return
		}
		// Clear the marker only on a clean finish. Anything else stays behind as
		// the recovery signal.
		if err := cache.RedisClient.Del(context.Background(), cronInflightKey(taskName)).Err(); err != nil {
			logger.Error("Cron task %s finished but its in-flight marker could not be cleared (it may be re-run): %v", taskName, err)
		}
	}()

	executeScheduledTasks(taskName)
	completed = true
}

// keepCronLeaseAlive extends the lease while the task is still running, so a job
// that outlives cronLeaseTTL cannot have a second pod start it concurrently.
//
// When the pod dies the heartbeat dies with it, the lease lapses within one TTL,
// and the work becomes recoverable instead of being pinned indefinitely.
func keepCronLeaseAlive(ctx context.Context, taskName string, owner string) {
	ticker := time.NewTicker(cronHeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := cache.RedisClient.Eval(
				ctx,
				cronExtendLeaseScript,
				[]string{cronLockKey(taskName)},
				owner,
				cronLeaseTTL.Milliseconds(),
			).Err(); err != nil {
				logger.Warn("Could not extend cron lease for %s: %v", taskName, err)
			}
		}
	}
}

func executeScheduledTasks(taskName string) {
	logger.Info("Running scheduled background task: " + taskName)

	switch taskName {
	case "example_task":
		// TODO: Add your custom logic here
		logger.Info("Executing example task...")
	default:
		logger.Warn("Unknown scheduled task: " + taskName)
	}
}
