import { Worker } from "../src/index.js";

const worker = new Worker(
  "emails",
  async (job) => {
    console.log("processing job", job.id, job.name, job.data);
    // ... do work ...
  },
  { connection: { host: "127.0.0.1", port: 7777 }, concurrency: 10 },
);

worker.on("completed", (job) => console.log("done", job.id));
worker.on("failed", (job, err) => console.error("failed", job.id, err));

process.on("SIGINT", async () => {
  await worker.close();
  process.exit(0);
});
