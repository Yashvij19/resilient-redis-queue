import { json } from 'node:stream/consumers';
import redis from './redis.js'
import type { Job } from './types.js';
import { pid } from 'node:process';
import { Redis } from 'ioredis';

const QUEUE_NAME='main_queue';

const PROCESSING_QUEUE='processing_queue';

const DELAYED_QUEUE='delayed_queue';

const DEAD_LETTER_QUEUE='dead_letter_queue';

let isShuttingDown = false;

export async function startWorker(workerId:number){

   console.log(`👷 Worker Loop #${workerId} started.`);

   const currentWorkerRedis = new Redis({host: '127.0.0.1', port: 6379 });

  // The Infinite Polling Loop
  //If we leave the loop as while (true), the loop is infinite. Even if our OS kill 
  // signal successfully flips the isShuttingDown variable to true, the loop doesn't care. 
  // It just says true is true and keeps pulling jobs.
  

    while(!isShuttingDown){

        try{

            // 1. The Atomic Grab 
            // Wait infinitely (0) until a job is in QUEUE_NAME, then move it to PROCESSING_QUEUE
        //       By changing the 0 to a 1, we tell Redis: "Block the connection, but if 1 second passes and you have no jobs, give up and return null."

        // Now, look at the exact flow of the new code:

        // The worker waits 1 second.

        // Redis returns null.

        // The if (jobId) check fails because there is no job.

        // The loop hits the bottom, goes back to the top, and checks isShuttingDown.

        // If the server is shutting down, the loop breaks gracefully, and the worker safely exits! If not, it waits for another second.

        // 3. We use the dedicated connection to block without freezing the other loops
            const JobId= await currentWorkerRedis.brpoplpush(QUEUE_NAME , PROCESSING_QUEUE , 1);

            if(JobId){

                console.log(`\n📦 Claimed Job ID: ${JobId}`);


                

                // 2. Fetch the actual payload from the Hash
                const jobDataStr=await redis.hget(`job:${JobId}`,'data');

                if(!jobDataStr){
                    console.error(`⚠️ Job data missing for ${JobId}. Removing from processing.`);
                    await redis.lrem(PROCESSING_QUEUE , 1, JobId);
                    continue;
                }

                const job:Job=JSON.parse(jobDataStr);


                job.claimedAt = Date.now();
                job.status = 'processing';
                await redis.hset(`job:${JobId}`, 'data', JSON.stringify(job));

                try{

                // 3. Do the actual work
                await processJob(job);

                // 4. Cleanup on Success
            // Remove the job ID  because we finished it
                await redis.lrem(PROCESSING_QUEUE , 1, JobId);

                // Update the job status in the hash to completed
                job.status='completed';
                await redis.hset(`job:${JobId}`, 'data' , JSON.stringify(job));


            }catch(error:any){

                //  THE SAFETY NET: The job threw an error.
                console.error(`❌ Job ${JobId} failed: ${error.message}`);
                job.attempts+=1;
                job.error=error.message;

                if(job.attempts>=job.maxRetries){
                    console.log();

                    job.status='dead';

                    const pipeline= redis.multi();

                    pipeline.hset(`job:${JobId}`,'data', JSON.stringify(job));
                    pipeline.lpush(DEAD_LETTER_QUEUE, JobId);
                    pipeline.lrem(PROCESSING_QUEUE,1,JobId);
                    await pipeline.exec();


                }else{
                    const delayMs=Math.pow(2,job.attempts)*1000;
                    job.nextRunAt=Date.now()+delayMs;
                    job.status='failed';
                    console.log();

                    const pipline=redis.multi();
                    pipline.hset(`job:${JobId}`, 'data', JSON.stringify(job));
                    pipline.zadd(DELAYED_QUEUE , job.nextRunAt , JobId);
                    pipline.lrem(PROCESSING_QUEUE, 1, JobId);

                    await pipline.exec();
                }


            }

         }
        }catch(error){
            console.error('🔴 Critical Worker Error:', error);

            await new Promise(resolve => setTimeout(resolve, 1000)); // Prevent fast loop crash
        }
    }
    await currentWorkerRedis.quit();
}

async function processJob(job:Job){

    console.log(`⚙️ Executing task: [${job.type}]. (Attempt ${job.attempts + 1}/${job.maxRetries})`);
    console.log(`📊 Payload attached:`, job.payload);

    // 1. Define the Idempotency Key
    // we use the job id as idempotency key 
    const idempotencyKey=`idempotency:${job.id}`;


    // 2. The Idempotency Check (SETNX)
  // We ask Redis: "Try to save this key. If it's already there, someone else did this!"
  // We also set an expiration (EX 86400) so this lock cleans itself up after 24 hours.
  // locaked is just an value that we use to save with the key idempotencyKey we can save anything like yash , fix etc 
    const lockAcquired=await redis.setnx(idempotencyKey , "locked");

    if(lockAcquired===0){

        // We didn't get the lock. That means this job's side-effect was ALREADY processed 
     // by a previous worker that crashed right after finishing the work.
     console.log(`🛡️ IDEMPOTENCY TRIGGERED: Job ${job.id} was already processed! Skipping execution.`);
        return;
    }


// Set the 24-hour expiration on our lock so it doesn't waste database memory forever
    await redis.expire(idempotencyKey , 86400);

    try{

        // Simulate network request or database write taking 1 second
        await new Promise((resolve)=>setTimeout(resolve , 1000) );

        const shouldCrash = job.payload?.simulateCrash || (job.type === 'crash_scenario');
        const shouldFail = job.payload?.simulateFail || (job.type === 'fail_scenario');
        const shouldBeFatal = job.payload?.forceFatal || (job.type === 'dead_scenario');

        if (shouldCrash) {
            console.log(`🔥 FATAL: Worker crashed AFTER doing the work, but BEFORE updating the queue!`);
            throw new Error("Simulated Post-Execution Crash!"); // This triggers our catch block
        }

        if (shouldFail && job.attempts < (job.payload?.failCountLimit ?? 2)) {
            console.log(`❌ Simulating transient network failure.`);
            throw new Error("Simulated Network Error!");
        }

        if (shouldBeFatal) {
            console.log(`💀 Simulating fatal error.`);
            throw new Error("Simulated Fatal Error!");
        }

        console.log(`✅ Task [${job.type}] completed successfully.`);
    }
    catch(error){
        // If the job crashes, we MUST remove the idempotency lock.
        // Why? Because if the crash happened BEFORE the database write actually succeeded,
        // we WANT the next worker to try again.
        // why not equl to bcoz this error comes after the everythongis doen but worker fail to chage the queue status 
        // so if this error comes we dont want to retry the job again since it already done but any other case we want the 
        // worer to try again that why we remove the lock
        if(error instanceof Error && error.message!=="Simulated Post-Execution Crash!"){
            await redis.del(idempotencyKey);
        }
        throw error; // Toss the error back to the worker loop to handle the retry
    }

}



 export async function startSweeper(){

    // The Sweeper gets its own infinite loop, checking every 2 seconds

    while(true){
        try{
            const now= Date.now();
            const VISIBILITY_TIMEOUT_MS = 5 * 60 * 1000; // 5 Minutes

            // 1. Ask Redis: "Are there any jobs in DELAYED_QUEUE with a score between 0 and right NOW?"
      // We use zrangebyscore to get them.

            const readyJobs=await redis.zrangebyscore(DELAYED_QUEUE , 0 , now);

            if(readyJobs.length>0){

                console.log(`♻️ Found ${readyJobs.length} delayed jobs ready to retry!`);

                for(const jobID of readyJobs){

                    // 2. The Atomic Move
          // We use a pipeline to safely remove it from the delayed queue
          // and push it back to the main queue at the exact same time.

                    const pipeline=redis.multi();
                    pipeline.zrem(DELAYED_QUEUE,jobID);
                    pipeline.lpush(QUEUE_NAME , jobID);
                    await pipeline.exec();

                    console.log(`🔙 Moved Job ${jobID} back to main queue.`);
                }

            }

            const processingIds= await redis.lrange(PROCESSING_QUEUE , 0 , -1);

            for(const jobID of processingIds){
                const jobDataStr=await redis.hget(`job:${jobID}`, 'data');

                if(jobDataStr){
                    const job = JSON.parse(jobDataStr);
                    if(job.claimedAt && (now-job.claimedAt > VISIBILITY_TIMEOUT_MS)){
                       console.log(`🚑 RESCUE: Job ${jobID} has been stuck for over 5 minutes. Worker likely died. Re-queuing!`);

                       const pipeline =redis.multi();
                       pipeline.lrem(PROCESSING_QUEUE, 1, jobID);
                       pipeline.lpush(QUEUE_NAME, jobID);


                       job.attempts+=1;
                       job.claimedAt =undefined;
                       pipeline.hset(`job:${jobID}`,'data',JSON.stringify(job));

                       await pipeline.exec();

                    }
                }
            }
        }
        catch(error){
            console.error('🔴 Sweeper Error:', error);
        }
        // 3. Pause the Sweeper for 2 seconds before checking again
         await new Promise(resolve => setTimeout(resolve, 2000));
    }   
 }


function handleShutdown(signal:string){
    console.log();
    isShuttingDown=true;
}

async function bootConcurrencyPool(concurrencyLevel:number){
    const workers=[];

    for(let i =1; i<=concurrencyLevel;i++){
        workers.push(startWorker(i));
    }

    // Wait for all loops to gracefully exit
  await Promise.all(workers);
}

startSweeper();
bootConcurrencyPool(5);
process.on('SIGTERM' , ()=>handleShutdown("SIGTERM"));
process.on('SIGINT', ()=>handleShutdown("SIGINT"));