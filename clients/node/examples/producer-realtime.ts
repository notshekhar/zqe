import { Queue } from "../src/index.js";

const conn = { host: "127.0.0.1", port: 7777 };
const queueName = "demo-queue";

let counter = 0;

function getRandomJob() {
  counter++;

  const r = Math.random();

  if (r < 0.25) {
    // High priority job
    return {
      name: "task",
      data: { id: counter, type: "PRIORITY", msg: "Important task!" },
      opts: { priority: -20, attempts: 5 },
    };
  } else if (r < 0.45) {
    // Delayed job (2s - 7s)
    const delay = 2000 + Math.floor(Math.random() * 5000);
    return {
      name: "task",
      data: { id: counter, type: "DELAYED", msg: `Delayed by ${delay}ms` },
      opts: { delay, attempts: 3 },
    };
  } else if (r < 0.65) {
    // Medium priority
    return {
      name: "task",
      data: { id: counter, type: "MEDIUM-PRIO", msg: "Medium priority" },
      opts: { priority: 10, attempts: 3 },
    };
  } else {
    // Normal FIFO job
    return {
      name: "task",
      data: { id: counter, type: "NORMAL", msg: "Normal job" },
      opts: { attempts: 3 },
    };
  }
}

async function main() {
  console.log("🚀 Producer starting... connecting to zqe");
  const queue = new Queue(queueName, { connection: conn });

  const start = Date.now();
  const log = (msg: string) => 
    console.log(`[PRODUCER] [${((Date.now() - start) / 1000).toFixed(1)}s] ${msg}`);

  log("Connected. Starting to push random jobs every ~900ms...");

  const interval = setInterval(async () => {
    try {
      const job = getRandomJob();
      const result = await queue.add(job.name, job.data, job.opts as any);

      const d = job.data as any;
      const extra = job.opts?.delay 
        ? ` (delay ${job.opts.delay}ms)` 
        : job.opts?.priority !== undefined 
          ? ` (prio ${job.opts.priority})` 
          : "";

      log(`Pushed #${result.job_id} [${d.type}] ${d.msg}${extra}`);
    } catch (e) {
      log(`Error: ${e}`);
    }
  }, 900);

  // Graceful shutdown
  process.on("SIGINT", async () => {
    log("Shutting down producer...");
    clearInterval(interval);
    await queue.close();
    log("Producer stopped.");
    process.exit(0);
  });
}

main().catch((err) => {
  console.error("Producer fatal error:", err);
  process.exit(1);
});
