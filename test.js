import { test } from "node:test";
import assert from "node:assert/strict";
import { mockClient } from "aws-sdk-client-mock";
import { SQSClient, SendMessageCommand, ReceiveMessageCommand, DeleteMessageCommand } from "@aws-sdk/client-sqs";
import { regionFromUrl, sendMessage, pollOnce, isReply, buildReply, sendReply, getReplyQueueUrl } from "./lib.js";

const URL = "https://sqs.ap-southeast-1.amazonaws.com/000000000000/test-queue";
const sqs = mockClient(SQSClient);
const client = new SQSClient({ region: "ap-southeast-1", credentials: { accessKeyId: "x", secretAccessKey: "x" } });

test("region is read from the queue URL", () => {
  assert.equal(regionFromUrl(URL), "ap-southeast-1");
  assert.equal(regionFromUrl("not a url"), undefined);
});

test("sendMessage sends the body to the queue", async () => {
  sqs.reset();
  sqs.on(SendMessageCommand).resolves({ MessageId: "m1" });
  assert.equal(await sendMessage(client, URL, "Hello World!"), "m1");
  const input = sqs.commandCalls(SendMessageCommand)[0].args[0].input;
  assert.deepEqual(input, { QueueUrl: URL, MessageBody: "Hello World!", MessageAttributes: undefined });
});

test("pollOnce long-polls, handles and deletes each message", async () => {
  sqs.reset();
  sqs.on(ReceiveMessageCommand).resolves({
    Messages: [
      { MessageId: "a", Body: "one", ReceiptHandle: "rh-a" },
      { MessageId: "b", Body: "two", ReceiptHandle: "rh-b" },
    ],
  });
  sqs.on(DeleteMessageCommand).resolves({});
  const seen = [];
  assert.equal(await pollOnce(client, URL, (m) => seen.push(m.Body)), 2);
  assert.deepEqual(seen, ["one", "two"]);
  assert.equal(sqs.commandCalls(ReceiveMessageCommand)[0].args[0].input.WaitTimeSeconds, 20);
  assert.deepEqual(sqs.commandCalls(DeleteMessageCommand).map((c) => c.args[0].input.ReceiptHandle), ["rh-a", "rh-b"]);
});

test("a failing handler leaves the message on the queue", async () => {
  sqs.reset();
  sqs.on(ReceiveMessageCommand).resolves({ Messages: [{ MessageId: "a", Body: "bad", ReceiptHandle: "rh-a" }] });
  const origErr = console.error; console.error = () => {};
  const n = await pollOnce(client, URL, () => { throw new Error("boom"); });
  console.error = origErr;
  assert.equal(n, 0);
  assert.equal(sqs.commandCalls(DeleteMessageCommand).length, 0);
});

test("an empty poll returns 0", async () => {
  sqs.reset();
  sqs.on(ReceiveMessageCommand).resolves({});
  assert.equal(await pollOnce(client, URL, () => {}), 0);
});

test("buildReply wraps the original message and marks it as a reply", () => {
  const msg = { MessageId: "abc", Body: "Hello World!" };
  const r = buildReply(msg, new Date("2026-01-01T00:00:00Z"));
  assert.deepEqual(JSON.parse(r.body), {
    type: "reply", inReplyTo: "abc", status: "processed", originalMessage: "Hello World!", processedAt: "2026-01-01T00:00:00.000Z",
  });
  assert.equal(isReply({ MessageAttributes: r.attributes }), true);
  assert.equal(isReply(msg), false);
});

test("sendReply sends to the reply queue with reply attributes", async () => {
  sqs.reset();
  sqs.on(SendMessageCommand).resolves({ MessageId: "r1" });
  assert.equal(await sendReply(client, URL, { MessageId: "abc", Body: "hi" }), "r1");
  const input = sqs.commandCalls(SendMessageCommand)[0].args[0].input;
  assert.equal(input.MessageAttributes.type.StringValue, "reply");
  assert.equal(input.MessageAttributes.inReplyTo.StringValue, "abc");
});

test("pollOnce asks SQS for message attributes", async () => {
  sqs.reset();
  sqs.on(ReceiveMessageCommand).resolves({});
  await pollOnce(client, URL, () => {});
  assert.deepEqual(sqs.commandCalls(ReceiveMessageCommand)[0].args[0].input.MessageAttributeNames, ["All"]);
});

test("reply queue defaults to the main queue", () => {
  delete process.env.SQS_REPLY_QUEUE_URL;
  assert.equal(getReplyQueueUrl(URL), URL);
  process.env.SQS_REPLY_QUEUE_URL = "https://example/replies";
  assert.equal(getReplyQueueUrl(URL), "https://example/replies");
  delete process.env.SQS_REPLY_QUEUE_URL;
});
