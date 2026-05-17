import { Queue } from "../src/index.js";

async function main() {
  const queue = new Queue("emails", {
    connection: { host: "127.0.0.1", port: 7777 },
  });

  const id = await queue.add("send", { to: "foo@bar.com", subject: "hi" }, { attempts: 5 });
  console.log("pushed job id:", id);

  await queue.close();
}

main().catch((e) => {
  console.error(e);
  process.exit(1);
});
