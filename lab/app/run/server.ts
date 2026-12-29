import 'reflect-metadata';
import { ServerKafka } from '@nestjs/microservices';

const { patterns, options } = JSON.parse(process.argv[2]);
const server: any = new ServerKafka({ ...options, client: { ...options.client, logLevel: 0 } });
server.logger = { log() {}, error() {}, warn() {}, debug() {}, verbose() {} };
patterns.forEach((pattern: string) => server.addHandler(pattern, async () => 'reply'));
await new Promise<void>((resolve, reject) => void server.listen((err: unknown) => (err ? reject(err) : resolve())));
process.on('message', async ({ id }: any) => {
  await server.close();
  process.send!({ id });
  process.exit(0);
});
process.on('disconnect', () => process.exit(0));
process.send!({ ready: true });
