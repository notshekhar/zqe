import { Worker } from "../src/index.js";

const conn = { host: "127.0.0.1", port: 7777 };
const queueName = "demo-queue";

async function main() {
  console.log("👷 Worker starting... connecting to zqe");
  const start = Date.now();

  const log = (msg: string) =>
    console.log(`[WORKER] [${((Date.now() - start) / 1000).toFixed(1)}s] ${msg}`);

  const worker = new Worker(
    queueName,
    async (job) => {
      const d = job.data as any;

      log(
        `▶️  Processing #${job.id} [${d.type}] ${d.msg} ` +
        `(attempt ${job.attempts}/${job.maxAttempts})`
      );

      // Simulate real work (300ms ~ 1500ms)
      const workDuration = 300 + Math.random() * 1200;
      await new Promise((r) => setTimeout(r, workDuration));

      // 10% chance to fail (so you can see retries + backoff)
      if (Math.random() < 0.10) {
        log(`❌  Simulated failure on #${job.id} — will retry`);
        throw new Error("transient error");
      }

      log(`✅  Finished #${job.id}`);
    },
    {
      connection: conn,
      concurrency: 3,
      autoExtendIntervalMs: 10000,
    }
  );

  worker.on("completed", (job) => {
    const d = job.data as any;
    log(`🎉  COMPLETED #${job.id} [${d.type}]`);
  });

  worker.on("failed", (job, err) => {
    const d = job.data as any;
    log(`💀  PERMANENTLY FAILED #${job.id} [${d.type}] — ${err.message}`);
  });

  log("Worker is running (concurrency=3). Waiting for jobs...");

  // Graceful shutdown
  process.on("SIGINT", async () => {
    log("Shutting down worker...");
    await worker.close();
    log("Worker stopped.");
    process.exit(0);
  });
}

main().catch((err) => {
  console.error("Worker fatal error:", err);
  process.exit(1);
});
