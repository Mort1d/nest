// One ClientKafka in a process of its own, driven over IPC, so that instances
// on different versions of Nest can share a consumer group
import 'reflect-metadata';
import { ClientKafka } from '@nestjs/microservices';
import { lastValueFrom, timeout } from 'rxjs';

const { patterns, options } = JSON.parse(process.argv[2]);
const client: any = new ClientKafka({
  ...options,
  client: { ...options.client, logLevel: 0 },
});
patterns.forEach((pattern: string) => client.subscribeToResponseOf(pattern));
const stats = { joins: 0, leader: false, metadataRequests: 0, coordinatorRequests: 0, unsubscribedTopics: 0, crashes: 0 };

const commands: Record<string, (...args: any[]) => Promise<unknown>> = {
  async connect() {
    await client.connect();
    const { consumer } = client;
    consumer.on(consumer.events.GROUP_JOIN, ({ payload }: any) => {
      stats.joins++;
      stats.leader = payload.isLeader;
    });
    consumer.on(consumer.events.REQUEST, ({ payload }: any) => {
      if (payload.apiName === 'Metadata') stats.metadataRequests++;
      if (payload.apiName === 'GroupCoordinator') stats.coordinatorRequests++;
    });
    consumer.on(consumer.events.RECEIVED_UNSUBSCRIBED_TOPICS, () => stats.unsubscribedTopics++);
    consumer.on(consumer.events.CRASH, () => stats.crashes++);
  },
  async ask(pattern: string, times = 1) {
    const results: Record<string, number> = {};
    await Promise.all(
      Array.from({ length: times }, () =>
        lastValueFrom(client.send(pattern, 'x').pipe(timeout(5000))).then(
          () => 'ok',
          (err: Error) => (/did not subscribe/.test(err.message) ? 'no reply partition' : err.message),
        ),
      ),
    ).then(all => all.forEach(result => (results[result] = (results[result] ?? 0) + 1)));
    return results;
  },
  async state() {
    return { ...stats, assignments: client.getConsumerAssignments() };
  },
  async close() {
    await client.close();
    setTimeout(() => process.exit(0), 50);
  },
};

process.on('message', async ({ id, command, args }: any) => {
  try {
    process.send!({ id, result: await commands[command](...args) });
  } catch (err) {
    process.send!({ id, error: (err as Error).message });
  }
});
process.on('disconnect', () => process.exit(0));
process.send!({ ready: true });
