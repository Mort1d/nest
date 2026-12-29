// node run.mjs <folder of the old version> <folder of the new version> <scenario>
// The folders hold an app with @nestjs/microservices; the scenarios are below.
import { fork } from 'node:child_process';
import { createRequire } from 'node:module';
import { resolve } from 'node:path';

const [oldDir, newDir, scenario] = process.argv.slice(2);
const { Kafka, logLevel, AssignerProtocol } = createRequire(resolve(newDir, 'x.js'))('kafkajs');
const brokers = (process.env.KAFKA_BROKER ?? 'localhost:9092').split(',');
const label = process.env.LABEL ?? '';
const id = `${scenario}-${Date.now()}-${Math.random().toString(36).slice(2, 6)}`;
const users = `${id}.users.get`;
const orders = `${id}.orders.get`;
const short = value => JSON.stringify(value).replaceAll(`${id}.`, '').replaceAll('"', '');
const say = text => console.log(`${label}${scenario}: ${text}`);
const sleep = ms => new Promise(done => setTimeout(done, ms));
const children = [];

function start(dir, file, args) {
  const child = fork(resolve(dir, 'run', file), [JSON.stringify(args)], {
    cwd: dir,
    execArgv: ['--import', '@swc-node/register/esm-register'],
    stdio: ['ignore', 'ignore', process.env.DEBUG ? 'inherit' : 'ignore', 'ipc'],
  });
  children.push(child);
  const pending = new Map();
  let next = 0;
  const ready = new Promise((done, fail) => {
    child.once('exit', code => fail(new Error(`${file} exited with ${code}`)));
    child.on('message', message => {
      if (message.ready) return done();
      const { resolve: ok, reject } = pending.get(message.id);
      message.error ? reject(new Error(message.error)) : ok(message.result);
    });
  });
  ready.catch(() => {});
  const call = async (command, ...callArgs) => {
    await ready;
    return new Promise((ok, reject) => {
      pending.set(++next, { resolve: ok, reject });
      child.send({ id: next, command, args: callArgs });
    });
  };
  return { ready, connect: () => call('connect'), ask: (pattern, times) => call('ask', pattern, times), state: () => call('state'), close: () => call('close') };
}
const member = (dir, patterns, options = {}) =>
  start(dir, 'member.ts', { patterns, options: { client: { brokers }, consumer: { groupId: id }, ...options } });

// With SASL=1 the broker checks permissions; "first" and "second" are its users
const as = username => ({ brokers, ...(process.env.SASL && { sasl: { mechanism: 'plain', username, password: `${username}-password` } }) });
const kafka = new Kafka({ ...as('admin'), logLevel: logLevel.NOTHING });
const admin = kafka.admin();
await admin.connect();
await admin.createTopics({ waitForLeaders: false, topics: [users, orders, `${users}.reply`, `${orders}.reply`].map(topic => ({ topic, numPartitions: 6 })) });
await sleep(1000);
const server = start(newDir, 'server.ts', { patterns: [users, orders], options: { client: as('admin'), consumer: { groupId: `${id}-s` } } });
await server.ready;

const scenarios = {
  // One old instance keeps running, a new one with a new pattern joins
  async deploy() {
    const first = member(oldDir, [users]);
    await first.connect();
    const second = member(newDir, [users, orders]);
    await second.connect();
    say(`new pattern on the new instance: ${short(await second.ask(orders, 100))}`);
    say(`old pattern on the new instance: ${short(await second.ask(users, 100))}, on the old one: ${short(await first.ask(users, 100))}`);
    const state = await first.state();
    say(`the old instance: leader ${state.leader}, reads ${short(Object.keys(state.assignments))}, unsubscribed topics received ${state.unsubscribedTopics}, crashes ${state.crashes}, metadata requests ${state.metadataRequests}, rebalances ${state.joins}`);
    await first.close();
    await sleep(5000);
    say(`new pattern once the old instance is gone: ${short(await second.ask(orders, 100))}`);
  },
  // Three old instances are replaced one by one, the oldest last
  async rolling() {
    const old = [];
    for (let i = 0; i < 3; i++) { old.push(member(oldDir, [users])); await old[i].connect(); }
    const now = [];
    const sum = (total, part) => { for (const key in part) total[key] = (total[key] ?? 0) + part[key]; return total; };
    const added = {}, kept = {};
    for (let i = 0; i < 3; i++) {
      now.push(member(newDir, [users, orders]));
      await now[i].connect();
      await sleep(1000);
      for (const instance of now) sum(added, await instance.ask(orders, 50));
      for (const instance of [...old, ...now]) sum(kept, await instance.ask(users, 50));
      await old.pop().close();
      await sleep(4500);
      if (old.length) for (const instance of now) sum(added, await instance.ask(orders, 50));
    }
    say(`while old instances are running: new pattern ${short(added)}, old pattern ${short(kept)}`);
    const after = {};
    for (const instance of now) sum(after, await instance.ask(orders, 50));
    say(`after the deployment: new pattern ${short(after)}`);
  },
  // The first client only emits events, so it has no reply topics
  async events() {
    const first = member(newDir, []);
    await first.connect();
    const second = member(newDir, [orders]);
    await second.connect();
    say(`requests of the second client: ${short(await second.ask(orders, 100))}`);
  },
  // All members subscribe to the same topics
  async same() {
    const members = [];
    for (let i = 0; i < 3; i++) { members.push(member(newDir, [users, orders])); await members[i].connect(); }
    await sleep(1000);
    const states = await Promise.all(members.map(m => m.state()));
    const results = await Promise.all(members.flatMap(m => [m.ask(users, 50), m.ask(orders, 50)]));
    say(`requests ${short(results)}; metadata requests of the leader ${states[0].metadataRequests}, rebalances ${states[0].joins}; assignments ${short(states.map(s => s.assignments))}`);
  },
  // The leader may not describe the reply topic that only the other one uses
  async denied() {
    await admin.createAcls({ acl: [{ resourceType: 2, resourceName: `${orders}.reply`, resourcePatternType: 3, principal: 'User:second', host: '*', operation: 2, permissionType: 3 }] });
    await sleep(1000);
    const first = member(oldDir, [users], { client: as('first') });
    await first.connect();
    const second = member(newDir, [users, orders], { client: as('second') });
    await second.connect();
    const state = await first.state();
    say(`old pattern ${short(await first.ask(users, 50))} and ${short(await second.ask(users, 50))}, new pattern ${short(await second.ask(orders, 50))}; the first instance: leader ${state.leader}, crashes ${state.crashes}`);
    await first.close();
    await sleep(5000);
    say(`once the first instance is gone: new pattern ${short(await second.ask(orders, 50))}`);
  },
  // The reply topic that only the second instance uses is deleted, then another instance joins
  async deleted() {
    const first = member(oldDir, [users]);
    await first.connect();
    const second = member(newDir, [users, orders]);
    await second.connect();
    say(`before: new pattern ${short(await second.ask(orders, 50))}`);
    await admin.deleteTopics({ topics: [`${orders}.reply`] });
    await sleep(4000);
    const third = member(newDir, [users]);
    await third.connect();
    await sleep(6000);
    const state = await first.state();
    const topics = await admin.listTopics();
    say(`after: old pattern ${short(await first.ask(users, 50))} and ${short(await third.ask(users, 50))}; the first instance: leader ${state.leader}, crashes ${state.crashes}; the topic exists again: ${topics.includes(`${orders}.reply`)}`);
  },
  async single() {
    const only = member(newDir, [users, orders]);
    await only.connect();
    say(`requests ${short([await only.ask(users, 50), await only.ask(orders, 50)])}`);
  },
  // A member of the group whose metadata cannot be read, and one that names odd topics
  async malformed() {
    const first = member(newDir, [users]);
    await first.connect();
    const raw = [];
    for (const metadata of [Buffer.from('garbage'), AssignerProtocol.MemberMetadata.encode({ version: 1, topics: ['__proto__', 'constructor', 'not/a/topic', ''], userData: Buffer.from('null') })]) {
      const consumer = kafka.consumer({
        groupId: `${id}-client`,
        partitionAssigners: [() => ({ name: 'NestReplyPartitionAssigner', version: 1, protocol: () => ({ name: 'NestReplyPartitionAssigner', metadata }), assign: async () => [] })],
      });
      await consumer.connect();
      await consumer.subscribe({ topics: [`${users}.reply`] });
      await consumer.run({ eachMessage: async () => {} });
      raw.push(consumer);
    }
    const second = member(newDir, [users, orders]);
    await second.connect();
    const state = await first.state();
    say(`with malformed members: old pattern ${short(await first.ask(users, 50))} and ${short(await second.ask(users, 50))}, new pattern ${short(await second.ask(orders, 50))}, leader ${state.leader}, crashes ${state.crashes}`);
    await Promise.all(raw.map(consumer => consumer.disconnect()));
    await sleep(5000);
    say(`once they are gone: new pattern ${short(await second.ask(orders, 50))}`);
  },
};
const before = (await admin.listTopics()).length;
try {
  await scenarios[scenario]();
  const created = (await admin.listTopics()).length - before;
  if (scenario === 'deploy') say(`topics created meanwhile: ${created}`);
} catch (err) {
  say(`FAILED ${err.stack}`);
  process.exitCode = 1;
}
await admin.disconnect().catch(() => {});
children.forEach(child => child.kill());
process.exit();
