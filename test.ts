import redis from './redis.js';
import { enqueue } from './queue.js';
import type { Job } from './types.js';

console.log("🚀 Starting background worker and sweeper...");
// Importing worker.ts will trigger startWorker() and startSweeper() automatically
import './worker.js';

async function getJob(jobId: string): Promise<Job | null> {
    const data = await redis.hget(`job:${jobId}`, 'data');
    return data ? JSON.parse(data) : null;
}

const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));

async function runTests() {
    try {
        console.log("🧹 Flushing Redis for clean test environment...");
        await redis.flushdb();

        console.log("\n=============================================");
        console.log("🏃 RUNNING TEST CASE 1: Successful Job Execution");
        console.log("=============================================");
        const successJobId = await enqueue("welcome_email", { userId: "user_test_1" });
        console.log(`Job enqueued: ${successJobId}`);

        console.log("Waiting for job to complete...");
        await sleep(2500);

        const successJob = await getJob(successJobId);
        if (!successJob) throw new Error("Job not found in Redis");
        console.log(`Job status: ${successJob.status}`);
        if (successJob.status !== 'completed') {
            throw new Error(`Expected completed, got ${successJob.status}`);
        }
        console.log("✅ Test Case 1 passed!");


        console.log("\n=============================================");
        console.log("🏃 RUNNING TEST CASE 2: Transient Fail & Retry (Delayed Queue)");
        console.log("=============================================");
        const retryJobId = await enqueue("fail_scenario", { 
            taskId: "test_retry_1", 
            simulateFail: true, 
            failCountLimit: 1 
        });
        console.log(`Job enqueued: ${retryJobId}`);

        console.log("Waiting for first attempt to fail...");
        await sleep(2000);

        let retryJob = await getJob(retryJobId);
        if (!retryJob) throw new Error("Job not found in Redis");
        console.log(`After 1st attempt: status=${retryJob.status}, attempts=${retryJob.attempts}`);
        if (retryJob.status !== 'failed') {
            throw new Error(`Expected status to be failed, got ${retryJob.status}`);
        }
        if (retryJob.attempts !== 1) {
            throw new Error(`Expected attempts to be 1, got ${retryJob.attempts}`);
        }

        console.log("Waiting for Sweeper to retry and complete the job...");
        await sleep(4500);

        retryJob = await getJob(retryJobId);
        if (!retryJob) throw new Error("Job not found in Redis");
        console.log(`After retry: status=${retryJob.status}, attempts=${retryJob.attempts}`);
        if (retryJob.status !== 'completed') {
            throw new Error(`Expected status to be completed, got ${retryJob.status}`);
        }
        console.log("✅ Test Case 2 passed!");


        console.log("\n=============================================");
        console.log("🏃 RUNNING TEST CASE 3: Max Retries Exceeded & DLQ Move");
        console.log("=============================================");
        const dlqJobId = await enqueue("dead_scenario", { 
            taskId: "test_fatal_1", 
            forceFatal: true 
        }, 2);
        console.log(`Job enqueued: ${dlqJobId}`);

        console.log("Waiting for job to exceed max retries and move to DLQ...");
        await sleep(7500);

        const dlqJob = await getJob(dlqJobId);
        if (!dlqJob) throw new Error("Job not found in Redis");
        console.log(`Final state: status=${dlqJob.status}, attempts=${dlqJob.attempts}, error=${dlqJob.error}`);
        if (dlqJob.status !== 'dead') {
            throw new Error(`Expected status to be dead, got ${dlqJob.status}`);
        }
        if (dlqJob.attempts !== 2) {
            throw new Error(`Expected attempts to be 2, got ${dlqJob.attempts}`);
        }
        
        const inDLQList = await redis.lrange('dead_letter_queue', 0, -1);
        console.log(`Dead Letter Queue List contents:`, inDLQList);
        if (!inDLQList.includes(dlqJobId)) {
            throw new Error(`Job ID ${dlqJobId} not found in dead_letter_queue list`);
        }
        console.log("✅ Test Case 3 passed!");


        console.log("\n=============================================");
        console.log("🏃 RUNNING TEST CASE 4: Idempotency Lock Safeguard");
        console.log("=============================================");
        const crashJobId = await enqueue("crash_scenario", { 
            transactionId: "tx_idem_99", 
            simulateCrash: true 
        }, 2);
        console.log(`Job enqueued: ${crashJobId}`);

        console.log("Waiting for post-execution crash (1st attempt)...");
        await sleep(2500);

        let crashJob = await getJob(crashJobId);
        if (!crashJob) throw new Error("Job not found in Redis");
        console.log(`After crash: status=${crashJob.status}, attempts=${crashJob.attempts}`);
        if (crashJob.status !== 'failed') {
            throw new Error(`Expected status to be failed, got ${crashJob.status}`);
        }

        const lockValue = await redis.get(`idempotency:${crashJobId}`);
        console.log(`Idempotency key value in Redis: ${lockValue}`);
        if (lockValue !== 'locked') {
            throw new Error("Expected idempotency lock to be active in Redis");
        }

        console.log("Waiting for retry with idempotency triggered...");
        await sleep(4500);

        crashJob = await getJob(crashJobId);
        if (!crashJob) throw new Error("Job not found in Redis");
        console.log(`After retry: status=${crashJob.status}, attempts=${crashJob.attempts}`);
        if (crashJob.status !== 'completed') {
            throw new Error(`Expected status to be completed on retry, got ${crashJob.status}`);
        }
        console.log("✅ Test Case 4 passed!");

        console.log("\n🎉 ALL TEST CASES PASSED SUCCESSFULLY!");
        process.exit(0);
    } catch (e: any) {
        console.error("\n❌ TEST FAILURE:", e.message);
        process.exit(1);
    }
}

async function runBombardMode() {
    try {
        console.log("💣 BOMBARDMENT MODE: Enqueueing 50 concurrent mixed scenario jobs...");
        const scenarios = [
            { type: 'welcome_email', payload: { action: 'success_email' } },
            { type: 'process_payment', payload: { action: 'success_payment' } },
            { type: 'fail_scenario', payload: { simulateFail: true, failCountLimit: 1 } },
            { type: 'crash_scenario', payload: { simulateCrash: true } },
            { type: 'dead_scenario', payload: { forceFatal: true }, maxRetries: 2 }
        ];

        const enqueuePromises = [];
        for (let i = 1; i <= 50; i++) {
            const index = Math.floor(Math.random() * scenarios.length);
            const sc = scenarios[index]!;
            const payload = { ...sc.payload, jobNum: i, timestamp: Date.now() };
            enqueuePromises.push(enqueue(sc.type, payload, sc.maxRetries ?? 3));
        }

        const jobIds = await Promise.all(enqueuePromises);
        console.log(`✅ Successfully enqueued ${jobIds.length} mixed concurrent jobs!`);
        console.log("Monitoring queue processing for 15 seconds... Watch the dashboard!");
        await sleep(15000);
        console.log("📊 Finished monitoring. Check dashboard for final completed status of all jobs!");
        process.exit(0);
    } catch (e: any) {
        console.error("\n❌ BOMBARDMENT FAILURE:", e.message);
        process.exit(1);
    }
}

const isBombardMode = process.argv.includes('--bombard') || process.argv.includes('bombard');
if (isBombardMode) {
    runBombardMode();
} else {
    runTests();
}
