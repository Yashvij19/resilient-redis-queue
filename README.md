# JobQue: High-Performance Concurrent Redis Job Queue

JobQue is a custom, high-performance concurrent job queue system built on top of **Node.js, TypeScript, and Redis**. It is designed with enterprise-grade reliability patterns including **atomic operations, idempotency locks, exponential backoff retries, and a visibility stuck-job rescue sweeper**.

The project features a **real-time HSL Glassmorphic Observability Dashboard** for visualizing the queue pipeline, managing jobs, and running automated test suites directly from the UI.

---

## 🛠️ Technology Stack

- **Backend Logic:** Node.js, TypeScript (ESM, `nodenext` module resolution)
- **API Server:** Fastify (High-speed routing and server hooks)
- **Database & Queue Storage:** Redis (using the robust `ioredis` client)
- **Frontend Dashboard:** Vanilla HTML5, CSS3 HSL-tailored variables (dark-mode glassmorphic theme), and Vanilla JavaScript
- **Tests & Scenarios:** TypeScript custom testing harness (`test.ts`)

---

## 🏗️ Architecture & Core Algorithms

JobQue is designed to handle high concurrency with zero data loss, using five core queue-reliability patterns:

### 1. Atomic State Transitions (`BRPOPLPUSH`)
To prevent race conditions where two workers grab the same job, JobQue utilizes Redis's atomic `BRPOPLPUSH` (Blocked Right Pop Left Push).
- It blocks the connection for up to 1 second waiting for a job in the main queue (`main_queue`).
- The moment a job is available, Redis atomically pops it from `main_queue` and pushes it into the `processing_queue` in a single transaction.
- Even with 100+ concurrent workers, Redis guarantees that **exactly one worker** will receive and process any given job ID.

### 2. Dedicated In-Memory Concurrency Pool
To maximize CPU usage without the memory footprint of spawning separate operating system processes, the worker runs a **Promise Concurrency Pool**:
- Spawns $N$ concurrent async worker loops in parallel inside a single Node.js thread.
- **Dedicated Connections:** Because `BRPOPLPUSH` blocks the Redis client, each worker loop gets its own dedicated `ioredis` connection instance. This prevents blocking calls from freezing updates like state writes (`HSET`) or delayed queue pushes (`ZADD`) on the shared Redis client.

### 3. Exponential Backoff Retries (`ZSet`)
When a transient failure occurs (e.g., network timeout), the job must not block other jobs, nor should it immediately hammer the failing service.
- **Delay Calculation:** On failure, the backoff delay is calculated exponentially: $\text{delay} = 2^{\text{attempts}} \times 1000\text{ ms}$.
- **Redis Sorted Set (`ZSet`):** The job ID is pushed into the `delayed_queue` ZSet. The job's score in the ZSet is set to the Unix timestamp of when the job is ready to be run (`Date.now() + delay`).
- **Sweeper Loop:** A background Sweeper runs periodically, checking: `zrangebyscore delayed_queue 0 currentTimestamp`. Any ready job IDs are popped and pushed back to the `main_queue` (Pending) atomically.

### 4. Idempotency Lock Guard (`SETNX`)
To prevent duplicate side-effects (e.g., charging a customer twice if a worker crashes right after doing the database write but before updating the queue status):
- The worker tries to set a key `idempotency:<jobId>` with a 24-hour expiration using `SETNX` (Set if Not Exists).
- If `SETNX` returns `0`, the lock is already held. The worker immediately logs `🛡️ IDEMPOTENCY TRIGGERED`, skips execution, and marks the job as successfully completed.
- If the job fails with a normal error, the lock is cleared so it can run again. If the worker crashes/dies completely, the lock is preserved, protecting the system on retry.

### 5. Stuck Job Rescue (Visibility Timeout)
If a worker crashes completely or the server loses power mid-execution, a job can get stuck in the `processing_queue` forever.
- When a worker claims a job, it writes `claimedAt: Date.now()` to the job's Redis hash.
- The Sweeper checks all jobs in `processing_queue`. If a job has been stuck there for over 5 minutes (`now - claimedAt > 300,000ms`), the Sweeper assumes the worker died, pops it out, increments its attempts, and pushes it back to `main_queue` for another worker to process.

---

## 🐛 Problems Debugged & Solved

During development, we resolved several critical bugs to ensure stability:

1. **Missing `hset` Persistence in Retry Path:** Fixed an issue where the worker updated the status to `'failed'` in memory on retry, but forgot to write it to the Redis hash. This caused the worker to get trapped in an infinite retry loop at Attempt 1, and prevented the dashboard from drawing the job in the **Delayed** column.
2. **`currentWorkerRedis.quit()` Location Flaw:** Relocated the `.quit()` call from inside the worker loop to outside the `while` loop, preventing connections from closing after the first iteration and crashing subsequent loops.
3. **Dynamic API Base Resolution:** Fixed CORS/404 errors when running index.html on secondary web servers (like VS Code Live Server on port `5500`) by dynamically pointing fetches to port `3000` and attaching CORS headers in Fastify.

---

## 🚀 How to Run the Code

Make sure you have **Node.js** and a local **Redis Server** (port `6379`) running.

### 1. Compile the TypeScript Code
Compile all `.ts` files to `.js` in the `dist` directory:
```bash
npm run build
```

### 2. Start the API Server (Frontend + Endpoints)
Start the Fastify observability server (runs on `http://localhost:3000`):
```bash
npm run start:api
```

### 3. Start the Concurrency Worker Pool
Start the worker process containing the Sweeper and 5 concurrent worker loops:
```bash
npm run start:worker
```

### 4. Open the Observability Dashboard
Navigate to **`http://localhost:3000`** in your browser. (Alternatively, you can open `index.html` via VS Code Live Server or double-click it in your file explorer, and it will connect via CORS to port 3000).

### 5. Run Automated Tests
You can run the full test suite (verifying success, failure backoffs, DLQs, and idempotency locks) in two ways:
- **CLI:** Run `npm test` in your terminal.
- **UI:** Click the **"Run Automated Tests"** button at the top of the dashboard. The real-time console log panel at the bottom of the page will show the tests compiling and running.

### 6. Bombard the Queue (Concurrent Load Test)
To stress test the system and watch 50 mixed scenario jobs get processed concurrently:
- **CLI:** Run `npm run bombard` in your terminal.
- **UI:** Click the red **"Bombard Concurrent Load"** button in the dashboard header.
