import { Queue, Worker } from "../src/index.js";

(async () => {
  const conn = { host: "127.0.0.1", port: 7777 };
  const q = new Queue("emails", { connection: conn });

  const start = Date.now();
  const ms = () => `+${(Date.now() - start).toString().padStart(4)}ms`;

  // 1) Normal FIFO push
  await q.add("send", { to: "alice@x.com" });
  await q.add("send", { to: "bob@x.com" });

  // 2) Priority push — lower number = higher priority. Delivered before FIFO.
  await q.add("send", { to: "vip@x.com", urgent: true }, { priority: 1 });

  // 3) Delayed push — visible only after 1.5s
  await q.add("send", { to: "later@x.com", scheduled: true }, { delay: 1500 });

  console.log(`${ms()}  pushed 4 (2 fifo + 1 priority + 1 delayed)`);

  let done = 0;
  const w = new Worker(
    "emails",
    async (job) => {
      console.log(
        `${ms()}  recv id=${job.id} prio?${(job.data as any).urgent ? "Y" : "N"}`,
        `delayed?${(job.data as any).scheduled ? "Y" : "N"}`,
        JSON.stringify(job.data),
      );
    },
    { connection: conn, concurrency: 2 },
  );

  w.on("completed", (job) => {
    console.log(`${ms()}  done id=${job.id}`);
    done++;
  });

  // Wait for all 4 (delayed needs >1.5s)
  while (done < 4 && Date.now() - start < 8000) {
    await new Promise((r) => setTimeout(r, 50));
  }

  await w.close();
  await q.close();
  console.log(`${ms()}  finished, done=${done}`);
  process.exit(done === 4 ? 0 : 1);
})().catch((e) => {
  console.error(e);
  process.exit(1);
});
