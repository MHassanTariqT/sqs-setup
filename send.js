import { loadEnv, getQueueUrl, makeClient, sendMessage } from "./lib.js";

loadEnv();
const body = process.argv.slice(2).join(" ");
if (!body.trim()) {
  console.error('Usage: npm run send-msg "Hello World!"');
  process.exit(1);
}

try {
  const queueUrl = getQueueUrl();
  const id = await sendMessage(makeClient(queueUrl), queueUrl, body);
  console.log(`Sent (MessageId ${id}): ${body}`);
} catch (err) {
  console.error("Send failed:", err.name, "-", err.message);
  process.exit(1);
}
