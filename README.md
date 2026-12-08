# sqs-cli

Send messages to an SQS queue and poll it.

## Setup

```bash
npm install
cp .env.example .env   # then put your queue URL in .env
```

AWS credentials come from the normal AWS chain: `aws configure` / `aws login` (~/.aws), `AWS_PROFILE`, or env vars.
The identity needs `sqs:SendMessage`, `sqs:ReceiveMessage` and `sqs:DeleteMessage` on the queue.

## Use

```bash
npm run dev                       # poll forever: print each event, reply to it, delete it (Ctrl+C to stop)
npm run send-msg "Hello World!"   # send one message (in another terminal)
npm test                          # unit tests (mocked, no AWS calls)
```

## Replies

For every event it receives, `npm run dev` sends a reply to `SQS_REPLY_QUEUE_URL` (defaults to the same queue):

```json
{"type":"reply","inReplyTo":"<event MessageId>","status":"processed","originalMessage":"Hello World!","processedAt":"<ISO time>"}
```

Replies carry the message attribute `type=reply`, and the poller never replies to a reply, so replying into
the same queue doesn't loop. Order per event: print -> send reply -> delete event. If the reply fails, the
event is not deleted and is retried. If the delete fails after the reply was sent, the event is retried and
may get a second reply (SQS delivers at least once), so readers should de-duplicate on `inReplyTo`.

Messages are deleted only after they are printed successfully. If handling fails, the message
reappears after the queue's visibility timeout and moves to the dead-letter queue after maxReceiveCount.
