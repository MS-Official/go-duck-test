# Scheduling, Cron Hooks, & Code Preservation

## 1. File Preservation (`// @go-duck-preserve`)
GO-DUCK uses an aggressive, stateful file generation engine. By default, running `import-gdl` overwrites controllers, models, and services based on the latest GDL schema.

### How to Protect Files:
If a developer manually modifies a generated file (e.g., adding custom business logic to a controller), they **MUST** add a comment line containing exactly `// @go-duck-preserve`, and nothing else on that line, typically at the very top of the file. When the CLI detects that line, it safely skips regenerating that specific file, protecting the custom logic.

### The `--reset` Flag:
If the schema diverges too far and you want to wipe out customizations to return to a baseline state, you can run `go-duck import-gdl my_schema.gdl -o . --reset`. This tells the CLI to ignore the preservation needles and aggressively overwrite all files.

---

## 2. Distributed Scheduled Tasks (Cron)

In a GO-DUCK generated app, you write your custom scheduled logic directly in the **`services/scheduler.go`** file! 
If you look inside that file, you will find a function called **`executeScheduledTasks(taskName string)`**. This is where you write your code:

```go
func executeScheduledTasks(taskName string) {
	logger.Info("Running scheduled background task: " + taskName)
	
	switch taskName {
	case "nightly_report":
		// Write your custom logic here!
		logger.Info("Executing nightly report...")
	case "sync_accounts":
		// Write another task here
	default:
		logger.Warn("Unknown scheduled task: " + taskName)
	}
}
```

### Why are there no clock times in the Go code?
**You do not specify the clock times in the Go code itself.** 

Because GO-DUCK generates a cloud-native app designed to scale across multiple pods (like in Kubernetes), hardcoding a timer in the Go code could cause a **"thundering herd"** where multiple pods all run the task at the exact same time.

### 🌩️ The Problem: The Thundering Herd
Imagine you have a microservice deployed on a Kubernetes cluster, and it's currently scaled up to run **5 replica pods** to handle high web traffic. You set up an internal timer to run a heavy database cleanup task every night at midnight.
1. At exactly 00:00, **all 5 pods might wake up at the exact same millisecond** and try to execute the exact same heavy database cleanup.
2. This sudden, simultaneous burst of identical heavy queries hitting the database is the "thundering herd." It causes massive CPU spikes, database deadlocks, and can instantly crash your infrastructure.

### 🛡️ The Solution: The Secure Webhook + Redis `SetNX`
Instead of internal loops, GO-DUCK uses a **Secure Webhook approach** protected by Distributed Locking (Redis `SETNX`).

1. **The External Trigger:** You set up your intervals (e.g., `0 0 * * *` for midnight) in an external trigger, such as a **Kubernetes CronJob** or AWS EventBridge.
2. **The HTTP Webhook:** At the specified time, that external service sends an HTTP request to your app:

   ```bash
   curl -X POST http://localhost:8080/test-go-duck/api/system/cron \
     -H "X-Cron-Token: YOUR_SECRET_TOKEN_FROM_CONFIG" \
     -H "Content-Type: application/json" \
     -d '{"task_name": "nightly_report"}'
   ```

3. **The Race Begins:** Let's say the load balancer accidentally routes the request to Pod A and Pod B simultaneously.
4. **The Lock Attempt:** Both pods immediately talk to the centralized Redis server and execute: `SETNX go-duck:system-cron:lock:nightly_report "locked"` with a 55-second expiration.
5. **The Atomic Winner:** Redis is strictly single-threaded for commands. It processes Pod A's request first (even if it won by a microsecond). Redis sets the key and returns `true` (success) to Pod A.
6. **The Loser Backs Off:** A microsecond later, Redis processes Pod B's request. Because the key already exists, `SETNX` fails and returns `false`.
7. **Execution:** 
   - **Pod A** sees it won the lock and proceeds to run the heavy database cleanup (`executeScheduledTasks("nightly_report")`).
   - **Pod B** sees it failed to get the lock, logs "Cron already running elsewhere, skipping", and instantly returns a `200 OK` without touching the database.

### Why 55 seconds?
The lock is given a Time-To-Live (TTL) of 55 seconds (for a cron that runs every 1 minute). This acts as a safety net. If Pod A wins the lock but instantly crashes due to an out-of-memory error before it can finish the job, the lock will automatically evaporate in 55 seconds, allowing another pod to safely attempt the job the next time the cron triggers.

This combination of the **`X-Cron-Token`** (to stop malicious external hackers) and **Redis `SetNX`** (to stop internal pod collisions) makes your scheduled webhooks completely robust for enterprise Kubernetes deployments!

### Paradigm B: The Internal Scheduler (`robfig/cron/v3`)
If you absolutely cannot use an external webhook, GO-DUCK still provides an internal interval-based scheduler in `services/scheduler.go` (as a commented-out `StartInternalCronScheduler` block).
Developers can uncomment this block. It utilizes the *exact same* Redis `SetNX` locking mechanism to guarantee that even if 5 pods have the internal timer running, only one instance executes the internal job at a time.
