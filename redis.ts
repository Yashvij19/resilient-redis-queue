import { Redis } from 'ioredis';

const redis = new Redis({
    host: '127.0.0.1',       // <--- ADD THIS LINE
  port: 6379,
    maxRetriesPerRequest: null,
});

redis.on('connect',()=> console.log('connected to Redis'))

redis.on('error',(error: any)=>console.log('Redis error:',error));

export default redis;