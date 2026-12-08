import { loadEnv, getQueueUrl, getReplyQueueUrl, makeClient, pollOnce, isReply, sendReply } from "./lib.js";

loadEnv();
const queueUrl = getQueueUrl();
const replyQueueUrl = getReplyQueueUrl(queueUrl);
const client = makeClient(queueUrl);
const controller = new AbortController();

process.on("SIGINT", () => {
  console.log("\nStopping...");
  controller.abort();
});

// Print each message. For normal messages, send a reply; replies themselves are only printed.
// If the reply fails, this throws, so the original is NOT deleted and will be retried.
async function handle(msg) {
  const sent = new Date(Number(msg.Attributes?.SentTimestamp)).toLocaleTimeString();
  if (isReply(msg)) {
    console.log(`[${sent}] reply  ${msg.Body}`);
    return;
  }
  console.log(`[${sent}] event  ${msg.Body}`);
  const replyId = await sendReply(client, replyQueueUrl, msg);
  console.log(`           -> replied (MessageId ${replyId})`);
}

const name = (u) => u.split("/").pop();
console.log(`Polling ${name(queueUrl)}, replying to ${name(replyQueueUrl)} (Ctrl+C to stop)...`);
let backoff = 1000;
while (!controller.signal.aborted) {
  try {
    await pollOnce(client, queueUrl, handle, { abortSignal: controller.signal });
    backoff = 1000;
  } catch (err) {
    if (controller.signal.aborted) break;
    console.error(`Poll failed (${err.name}: ${err.message}). Retrying in ${backoff / 1000}s`);
    await new Promise((r) => setTimeout(r, backoff));
    backoff = Math.min(backoff * 2, 30000);
  }
}
