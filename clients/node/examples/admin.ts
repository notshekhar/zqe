import { AdminClient, Queue } from "../src/index.js";

(async () => {
  const q = new Queue("emails", { connection: { host: "127.0.0.1", port: 7777 } });
  await q.add("send", { to: "a@x.com" });
  await q.add("send", { to: "b@x.com" }, { priority: 1 });
  await q.add("send", { to: "later@x.com" }, { delay: 60_000 });

  const admin = new AdminClient({ connection: { host: "127.0.0.1", port: 7777 } });
  const stats = await admin.stats();
  console.log("stats", JSON.stringify(stats, null, 2));

  await admin.pause("emails");
  console.log("paused emails");

  await admin.resume("emails");
  console.log("resumed emails");

  await admin.close();
  await q.close();
})().catch((e) => {
  console.error(e);
  process.exit(1);
});
