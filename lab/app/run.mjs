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

async function joinedBy(metadata) {
  const first = member(newDir, [users]);
  await first.connect();
  const raw = kafka.consumer({
    groupId: `${id}-client`,
    partitionAssigners: [() => ({ name: 'NestReplyPartitionAssigner', version: 1, protocol: () => ({ name: 'NestReplyPartitionAssigner', metadata }), assign: async () => [] })],
  });
  await raw.connect();
  await raw.subscribe({ topics: [`${users}.reply`] });
  await raw.run({ eachMessage: async () => {} });
  const second = member(newDir, [users, orders]);
  await second.connect();
  const state = await first.state();
  say(`with it in the group: old pattern ${short(await first.ask(users, 50))} and ${short(await second.ask(users, 50))}, new pattern ${short(await second.ask(orders, 50))}; the first instance: leader ${state.leader}, crashes ${state.crashes}`);
  await raw.disconnect();
  await sleep(5000);
  say(`once it is gone: new pattern ${short(await second.ask(orders, 50))}`);
}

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
    say(`the old instance: leader ${state.leader}, reads ${short(Object.keys(state.assignments))}, unsubscribed topics received ${state.unsubscribedTopics}, crashes ${state.crashes}, requests for metadata ${state.metadataRequests} and for the coordinator ${state.coordinatorRequests}, rebalances ${state.joins}`);
    await first.close();
    await sleep(5000);
    say(`new pattern once the old instance is gone: ${short(await second.ask(orders, 100))}`);
  },
  // Three old instances are replaced one by one. The first one leads the group, and it stops last, or
  // first with ORDER="leader first". The broker then picks any of the others as the next leader.
  async rolling() {
    const order = process.env.ORDER ?? 'leader last';
    const old = [], now = [];
    const sum = (total, part) => { for (const key in part) total[key] = (total[key] ?? 0) + part[key]; return total; };
    const added = {}, kept = {}, leaders = [];
    for (let i = 0; i < 3; i++) { old.push(member(oldDir, [users])); await old[i].connect(); }
    const ask = async () => {
      for (const instance of now) sum(added, await instance.ask(orders, 50));
      const states = await Promise.all([...old, ...now].map(instance => instance.state()));
      leaders.push(states.findIndex(state => state.leader) < old.length ? 'old' : 'new');
    };
    for (let i = 0; i < 3; i++) {
      now.push(member(newDir, [users, orders]));
      await now[i].connect();
      await sleep(1000);
      await ask();
      for (const instance of [...old, ...now]) sum(kept, await instance.ask(users, 50));
      await (order === 'leader first' ? old.shift() : old.pop()).close();
      await sleep(4500);
      if (old.length) await ask();
    }
    say(`${order}, while old instances are running: new pattern ${short(added)}, old pattern ${short(kept)}; leader after each step: ${leaders.join(' ')}`);
    const after = {};
    for (const instance of now) sum(after, await instance.ask(orders, 50));
    say(`${order}, after the deployment: new pattern ${short(after)}`);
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
    say(`requests ${short(results)}; requests of the leader for metadata ${states[0].metadataRequests} and for the coordinator ${states[0].coordinatorRequests}, rebalances ${states[0].joins}; assignments ${short(states.map(s => s.assignments))}`);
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
  // A reply topic is deleted while it is in use, then a third instance joins. With ORDER="user first" the
  // instance that uses the topic leads the group, so that it also works on master.
  async deletedTopic() {
    const userLeads = process.env.ORDER === 'user first';
    const text = userLeads ? 'the user of the topic leads' : 'another instance leads';
    const user = member(newDir, [users, orders]);
    const other = member(oldDir, [users]);
    for (const instance of userLeads ? [user, other] : [other, user]) await instance.connect();
    const probe = member(oldDir, [users], { consumer: { groupId: `${id}-probe` } });
    await probe.connect();
    say(`${text}, before: ${short(await user.ask(orders, 20))}`);
    await admin.deleteTopics({ topics: [`${orders}.reply`] });
    const deletedAt = Date.now();
    const seconds = () => Math.round((Date.now() - deletedAt) / 1000);
    let joined = 'not yet';
    const third = member(newDir, [users]);
    setTimeout(() => third.connect().then(() => (joined = `after ${seconds()} s`), err => (joined = err.message)), 4000);
    for (const wait of [2, 20, 45]) {
      await sleep(Math.max(0, deletedAt + wait * 1000 - Date.now()));
      const [a, b, state, own] = await Promise.all([other.ask(users, 5), probe.ask(users, 5), user.state(), other.state()]);
      say(`${text}, ${String(wait).padStart(2)} s: the other instance ${short(a)}, another group ${short(b)}, joins ${own.joins}/${state.joins}, crashes ${own.crashes}/${state.crashes}, third instance joined ${joined}`);
    }
  },
  async single() {
    const only = member(newDir, [users, orders]);
    await only.connect();
    say(`requests ${short([await only.ask(users, 50), await only.ask(orders, 50)])}`);
  },
  // A member that subscribes to topics the broker refuses, and one whose metadata cannot be read
  oddTopics: () => joinedBy(AssignerProtocol.MemberMetadata.encode({ version: 1, topics: ['__proto__', 'constructor', 'not/a/topic', ''], userData: Buffer.from('null') })),
  unreadable: () => joinedBy(Buffer.from('garbage')),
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
