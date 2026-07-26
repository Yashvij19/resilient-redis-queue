export type JobStatus='pending'|'processing'|'completed'|'failed'|'dead';

export interface Job{

    id:string;
    type:string;
    payload:any; // The actual data needed for the job
    status:JobStatus;
    attempts:number; // How many times have we tried this?
    maxRetries:number;  // When do we give up and send it to the DLQ?
    createdAt:number;  // Unix timestamp
    nextRunAt:number;   // Unix timestamp
    error?:string;  // The reason it failed last time
    claimedAt?:number

}