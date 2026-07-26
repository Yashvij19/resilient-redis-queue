import { enqueue } from "./queue.js"

async function run(){

    console.log("startig phase 1");

    const JobId=await enqueue('send_welcome_email',{
        userId:'1235',
        email:'newUser@gmail.com'
    });

    console.log(`Test complete. Check your Redis instance for job:${JobId}`);
    process.exit(0);

}

run();