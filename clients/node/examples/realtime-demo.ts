import { Queue, Worker } from "../src/index.js";

const conn = { host: "127.0.0.1", port: 7777 };
const queueName = "realtime-demo";

let jobCounter = 0;

function randomJob() {
  jobCounter++;
  const types = ["normal", "priority", "delayed"] as const;
  const type = types[Math.floor(Math.random() * types.length)];

  const baseData = {
    id: jobCounter,
    type,
    ts: Date.now(),
  };

  switch (type) {
    case "normal":
      return {
        name: "process",
        data: { ...baseData, msg: "normal job" },
        opts: { attempts: 3 },
      };

    case "priority":
      // lower number = higher priority
      const prio = Math.random() > 0.5 ? -10 : 5;
      return {
        name: "process",
        data: { ...baseData, msg: `HIGH PRIORITY (${prio})` },
        opts: { priority: prio, attempts: 3 },
      };

    case "delayed":
      const delay = 1500 + Math.floor(Math.random() * 6500); // 1.5s - 8s
      return {
        name: "process",
        data: { ...baseData, msg: `DELAYED ${delay}ms` },
        opts: { delay, attempts: 3 },
      };
  }
}

async function main() {
  console.log("🚀 Connecting to zqe at 127.0.0.1:7777 ...");

  const queue = new Queue(queueName, { connection: conn });

  const start = Date.now();
  const log = (msg: string) =>
    console.log(`[${((Date.now() - start) / 1000).toFixed(1)}s] ${msg}`);

  // === WORKER (consumer) ===
  const worker = new Worker(
    queueName,
    async (job) => {
      const d = job.data as any;
      log(
        `📥  DELIVERED  id=${job.id}  [${d.type}]  ${d.msg}  ` +
          `(attempt ${job.attempts}/${job.maxAttempts})`
      );

      // Simulate some work
      const workTime = 300 + Math.random() * 1200;
      await new Promise((r) => setTimeout(r, workTime));

      // Occasionally simulate a failure to see retries
      if (Math.random() < 0.12) {
        log(`❌  JOB FAILED (will retry)  id=${job.id}`);
        throw new Error("simulated transient error");
      }
    },
    {
      connection: conn,
      concurrency: 4,
      autoExtendIntervalMs: 8000,
    }
  );

  worker.on("completed", (job) => {
    const d = job.data as any;
    log(`✅  COMPLETED   id=${job.id}  [${d.type}]`);
  });

  worker.on("failed", (job, err) => {
    const d = job.data as any;
    log(`💀  FAILED (max attempts)  id=${job.id}  [${d.type}]  ${err.message}`);
  });

  log("Worker started (concurrency=4)");

  // === PRODUCER (continuous random jobs) ===
  log("Starting continuous producer... (Ctrl+C to stop)");

  const producerLoop = setInterval(async () => {
    try {
      const jobSpec = randomJob();
      const result = await queue.add(jobSpec.name, jobSpec.data, jobSpec.opts as any);

      const d = jobSpec.data as any;
      const delayInfo = jobSpec.opts?.delay ? ` (delay ${jobSpec.opts.delay}ms)` : "";
      const prioInfo = jobSpec.opts?.priority !== undefined ? ` (prio ${jobSpec.opts.priority})` : "";

      log(`📤  PUSHED     id=${result.job_id}  [${d.type}]  ${d.msg}${delayInfo}${prioInfo}`);
    } catch (e) {
      log(`ERROR pushing: ${e}`);
    }
  }, 1100); // push a job roughly every 1.1 seconds

  // Graceful shutdown
  process.on("SIGINT", async () => {
    log("Shutting down...");
    clearInterval(producerLoop);
    await worker.close();
    await queue.close();
    log("Bye!");
    process.exit(0);
  });

  // Keep process alive
  console.log("\n=== Watching zqe in realtime ===\n");
}

main().catch((err) => {
  console.error("Fatal error:", err);
  process.exit(1);
});
