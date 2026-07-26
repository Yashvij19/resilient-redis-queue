import Fastify from 'fastify';
import redis from './redis.js';
import { enqueue } from './queue.js';
import { promises as fs } from 'fs';
import path from 'path';
import { fileURLToPath } from 'url';
import { exec } from 'child_process';
import { promisify } from 'util';

const execPromise = promisify(exec);

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const fastify = Fastify({ logger: false });

fastify.addHook('onRequest', async (request, reply) => {
    reply.header('Access-Control-Allow-Origin', '*');
    reply.header('Access-Control-Allow-Methods', 'GET, POST, PUT, DELETE, OPTIONS');
    reply.header('Access-Control-Allow-Headers', 'Content-Type, Authorization');
    
    if (request.method === 'OPTIONS') {
        return reply.status(204).send();
    }
});

const QUEUE_NAME = 'main_queue';
const PROCESSING_QUEUE = 'processing_queue';
const DELAYED_QUEUE = 'delayed_queue';
const DEAD_LETTER_QUEUE = 'dead_letter_queue';


fastify.get('/queue/metrics', async (request, reply) => {
    try {
        const pipeline = redis.multi();
        pipeline.llen(QUEUE_NAME);
        pipeline.llen(PROCESSING_QUEUE);
        pipeline.llen(DEAD_LETTER_QUEUE);
        pipeline.zcard(DELAYED_QUEUE);

        const result = await pipeline.exec();

        const metrics = {
            pendingJobs: result?.[0]?.[1] || 0,
            inFlightJobs: result?.[1]?.[1] || 0,
            deadJobs: result?.[2]?.[1] || 0,
            delayedJobs: result?.[3]?.[1] || 0,
        };

        return reply.send({
            success: true,
            metrics
        });
    } catch (error) {
        fastify.log.error(error);
        return reply.status(500).send({
            success: false,
            error: 'Failed to fetch metrics'
        });
    }
});

fastify.get("/queue/dlq" , async(request , reply)=>{
    try{

        const deadJobIds= await redis.lrange(DEAD_LETTER_QUEUE , 0 , 49);

        if(deadJobIds.length===0){
            return reply.send({
                success:true,
                deadJobs:[]
            })
        }

        const pipline = redis.multi();
        deadJobIds.forEach(id=>{
            pipline.hget(`job:${id}` , 'data');
        })

        const results = await pipline.exec();

       const deadJobs = results
        ?.map(result => result[1] ? JSON.parse(result[1] as string) : null)
        .filter(job => job !== null);

        return reply.send({ success: true, deadJobs });
    }catch(error){
        fastify.log.error(error);
        return  reply.status(500).send({ error: 'Failed to fetch DLQ' });
    }
})

fastify.get('/', async (request, reply) => {
    try {
        let htmlPath = path.join(__dirname, 'index.html');
        try {
            await fs.access(htmlPath);
        } catch {
            htmlPath = path.join(__dirname, '../index.html');
        }
        const content = await fs.readFile(htmlPath, 'utf8');
        reply.type('text/html');
        return reply.send(content);
    } catch (error: any) {
        return reply.status(500).send('Failed to load dashboard html: ' + error.message);
    }
});

fastify.post('/queue/enqueue', async (request, reply) => {
    try {
        const { type, payload, maxRetries } = request.body as {
            type: string;
            payload: any;
            maxRetries?: number;
        };
        if (!type) {
            return reply.status(400).send({ success: false, error: 'Job type is required' });
        }
        const jobId = await enqueue(type, payload, maxRetries);
        return reply.send({ success: true, jobId });
    } catch (error: any) {
        fastify.log.error(error);
        return reply.status(500).send({ success: false, error: error.message });
    }
});

fastify.get('/queue/jobs', async (request, reply) => {
    try {
        const keys = await redis.keys('job:*');
        if (keys.length === 0) {
            return reply.send({
                success: true,
                jobs: { pending: [], processing: [], delayed: [], dead: [], completed: [] }
            });
        }
        const pipeline = redis.multi();
        keys.forEach(key => pipeline.hget(key, 'data'));
        const results = await pipeline.exec();
        
        const jobsList = results
            ? results
                .map(r => r[1] ? JSON.parse(r[1] as string) : null)
                .filter((j): j is any => j !== null)
            : [];
            
        const categorized = {
            pending: jobsList.filter(j => j.status === 'pending'),
            processing: jobsList.filter(j => j.status === 'processing'),
            delayed: jobsList.filter(j => j.status === 'failed'),
            dead: jobsList.filter(j => j.status === 'dead'),
            completed: jobsList.filter(j => j.status === 'completed'),
        };
        
        return reply.send({ success: true, jobs: categorized });
    } catch (error: any) {
        fastify.log.error(error);
        return reply.status(500).send({ success: false, error: error.message });
    }
});

fastify.post('/queue/clear', async (request, reply) => {
    try {
        await redis.flushdb();
        return reply.send({ success: true, message: 'Database flushed successfully' });
    } catch (error: any) {
        fastify.log.error(error);
        return reply.status(500).send({ success: false, error: error.message });
    }
});

fastify.post('/queue/bombard', async (request, reply) => {
    try {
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
        return reply.send({ success: true, count: jobIds.length });
    } catch (error: any) {
        fastify.log.error(error);
        return reply.status(500).send({ success: false, error: error.message });
    }
});

fastify.post('/queue/run-tests', async (request, reply) => {
    try {
        // Compile any TS changes first and then run test.js
        const { stdout, stderr } = await execPromise('npx tsc && node dist/test.js');
        return reply.send({ success: true, output: stdout + '\n' + stderr });
    } catch (error: any) {
        fastify.log.error(error);
        return reply.status(500).send({
            success: false,
            error: error.message,
            output: (error.stdout || '') + '\n' + (error.stderr || '')
        });
    }
});

const start = async()=>{
    try{
        await fastify.listen({
            port:3000 , host:'0.0.0.0'
        });
        console.log("Observability API running at http://localhost:3000")
    }
    catch (err) {
    fastify.log.error(err);
    process.exit(1);
  }
}

start();