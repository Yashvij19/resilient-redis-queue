import {v4 as uuidv4} from 'uuid';  
import redis from './redis.js';
import type {Job} from './types.js';
import { create } from 'domain';


const QUEUE_NAME='main_queue';

export async function enqueue (type:string , payload:any,maxRetries=3):Promise<string>{

    const jobId=uuidv4();
    const job:Job={
        id:jobId,
        type,
        payload,
        status:'pending',
        attempts:0,
        maxRetries,
        createdAt:Date.now(),
        nextRunAt:Date.now(),
    };

    // We use a Redis Pipeline (multi) to execute multiple commands at once.
  // This is slightly faster and safer than sending them one by one.

    const pipline = redis.multi();


    // 1. Save the job data into a Hash. 
  // We stringify the job because Redis Hashes only store strings.
    pipline.hset(`job:${jobId}`,'data',JSON.stringify(job));


    // 2. Push the Job ID onto the left side of our waiting line (List).
    pipline.lpush(QUEUE_NAME, jobId);


    // Execute the pipeline
    await pipline.exec();

    console.log(`✅ Job ${jobId} enqueued successfully.`);
    return jobId;
}