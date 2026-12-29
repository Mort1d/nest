// First starts in a row, each with a new topic: half ServerKafka, half ClientKafka
import 'reflect-metadata';
import { ClientKafka, ServerKafka } from '@nestjs/microservices';

const runs = 40;
const id = `series-${Date.now()}`;
const results: { ok: boolean; refusals: number }[] = [];

async function start(i: number) {
  let refusals = 0;
  const logCreator = () => (entry: any) => {
    if (/host this topic/.test(entry.log.error ?? '')) refusals++;
  };
  const options: any = {
    client: { brokers: ['localhost:9092'], logCreator },
    consumer: { groupId: `${id}-${i}` },
  };
  let error: any;
  if (i % 2) {
    const client = new ClientKafka(options);
    client.subscribeToResponseOf(`${id}.${i}`);
    await client.connect().catch(err => (error = err));
    void client.close().catch(() => {});
  } else {
    const server = new ServerKafka(options);
    server.addHandler(`${id}.${i}`, (async () => {}) as any, true);
    await new Promise<void>(resolve => {
      void server.listen(err => {
        error = err;
        resolve();
      });
    });
    void server.close().catch(() => {});
  }
  results.push({ ok: !error, refusals });
}

let next = 0;
await Promise.all(
  Array.from({ length: 4 }, async () => {
    while (next < runs) await start(next++);
  }),
);
const refusals: Record<string, number> = {};
for (const result of results) refusals[result.refusals] = (refusals[result.refusals] ?? 0) + 1;
console.log(`first starts: ${results.filter(result => result.ok).length} of ${runs} worked, refused requests per start: ${JSON.stringify(refusals)}`);
process.exit(0);
