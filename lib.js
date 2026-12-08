import {
  SQSClient,
  SendMessageCommand,
  ReceiveMessageCommand,
  DeleteMessageCommand,
} from "@aws-sdk/client-sqs";

// Load .env from the project folder if there is one (Node 20.12+).
export function loadEnv() {
  try {
    process.loadEnvFile();
  } catch {
    // No .env file: fall back to variables already set in the shell.
  }
}

export function getQueueUrl() {
  const url = process.env.SQS_QUEUE_URL;
  if (!url) {
    throw new Error("SQS_QUEUE_URL is not set. Copy .env.example to .env and fill it in.");
  }
  return url;
}

// https://sqs.<region>.amazonaws.com/<account>/<name> -> <region>
export function regionFromUrl(url) {
  const m = /^https:\/\/sqs\.([a-z0-9-]+)\.amazonaws\.com\//.exec(url);
  return m ? m[1] : undefined;
}

export function makeClient(queueUrl) {
  // Credentials come from the default AWS chain: env vars, ~/.aws profile (AWS_PROFILE), SSO, etc.
  return new SQSClient({ region: process.env.AWS_REGION || regionFromUrl(queueUrl) });
}

export function getReplyQueueUrl(queueUrl) {
  return process.env.SQS_REPLY_QUEUE_URL || queueUrl;
}

export async function sendMessage(client, queueUrl, body, attributes) {
  const res = await client.send(
    new SendMessageCommand({ QueueUrl: queueUrl, MessageBody: body, MessageAttributes: attributes }),
  );
  return res.MessageId;
}

// Replies carry a "type=reply" attribute so the poller never replies to a reply (no infinite loop
// when replies go back into the same queue).
export function isReply(msg) {
  return msg.MessageAttributes?.type?.StringValue === "reply";
}

export function buildReply(msg, now = new Date()) {
  return {
    body: JSON.stringify({
      type: "reply",
      inReplyTo: msg.MessageId,
      status: "processed",
      originalMessage: msg.Body,
      processedAt: now.toISOString(),
    }),
    attributes: {
      type: { DataType: "String", StringValue: "reply" },
      inReplyTo: { DataType: "String", StringValue: msg.MessageId },
    },
  };
}

export async function sendReply(client, replyQueueUrl, msg) {
  const { body, attributes } = buildReply(msg);
  return sendMessage(client, replyQueueUrl, body, attributes);
}

// One long-poll round. Calls onMessage for each message and deletes it only if onMessage succeeds,
// so a failed message reappears after the visibility timeout (and goes to the DLQ after maxReceiveCount).
export async function pollOnce(client, queueUrl, onMessage, { waitSeconds = 20, abortSignal } = {}) {
  const res = await client.send(
    new ReceiveMessageCommand({
      QueueUrl: queueUrl,
      MaxNumberOfMessages: 10,
      WaitTimeSeconds: waitSeconds,
      MessageSystemAttributeNames: ["SentTimestamp", "ApproximateReceiveCount"],
      MessageAttributeNames: ["All"],
    }),
    { abortSignal },
  );
  let handled = 0;
  for (const msg of res.Messages ?? []) {
    try {
      await onMessage(msg);
    } catch (err) {
      console.error(`Handler failed for ${msg.MessageId}, leaving it on the queue:`, err.message);
      continue;
    }
    await client.send(new DeleteMessageCommand({ QueueUrl: queueUrl, ReceiptHandle: msg.ReceiptHandle }));
    handled++;
  }
  return handled;
}
