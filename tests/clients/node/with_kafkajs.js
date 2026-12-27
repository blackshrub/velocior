// kafkajs, written in JavaScript.
import { readFileSync } from 'node:fs';
import { setTimeout as sleep } from 'node:timers/promises';
import { promisify } from 'node:util';
import zlib from 'node:zlib';
import kafkajs from 'kafkajs';
import Snappy from 'kafkajs-snappy';
import { compressFrame, decompressFrame } from 'lz4-napi';

const { Kafka, CompressionCodecs, CompressionTypes, Partitioners, logLevel } = kafkajs;
// gzip is built in. For the others kafkajs asks its users to bring the codec.
CompressionCodecs[CompressionTypes.Snappy] = Snappy;
CompressionCodecs[CompressionTypes.LZ4] = () => ({ compress: (encoder) => compressFrame(encoder.buffer), decompress: decompressFrame });
CompressionCodecs[CompressionTypes.ZSTD] = () => ({ compress: (encoder) => promisify(zlib.zstdCompress)(encoder.buffer), decompress: promisify(zlib.zstdDecompress) });

const [partitions, first, each, some] = [6, 5000, 500, 100];
const address = process.argv[2], topic = 'clients.kafkajs', group = `${topic}.readers`;
const kafka = new Kafka({ clientId: 'velocior-clients', brokers: [address], logLevel: logLevel.ERROR }), admin = kafka.admin();
let written = 0;
const next = (count) => Array.from({ length: count }, () => written++);
const record = (n) => ({ key: `key-${n % 97}`, value: `value ${n}`, headers: { number: `${n}` } });
const check = (right, wrong) => { if (!right) throw new Error(wrong); };

async function write(numbers, compression) {
  const producer = kafka.producer({ createPartitioner: Partitioners.DefaultPartitioner });
  await producer.connect();
  for (let i = 0; i < numbers.length; i += 250) await producer.send({ topic, compression, messages: numbers.slice(i, i + 250).map(record) });
  await producer.disconnect();
}

// Each member gets the records of a key in their order, and none twice. A second member may get one again: a partition that moves to it begins where the
// group has confirmed.
async function read(numbers, members, groupId = group) {
  const all = new Set(numbers), left = new Set(numbers), last = new Map(), there = new Set(), consumers = [];
  await new Promise((done, failed) => {
    const late = setTimeout(() => failed(new Error(`${left.size} records are missing, and ${there.size} of ${members} members have read something`)), 40000);
    const finish = () => { clearTimeout(late); setTimeout(done, 1000); }; // A second longer, for what should not come any more.
    const eachMessage = (member) => async ({ message }) => {
      const n = Number(message.value.toString().split(' ')[1]), came = { key: `${message.key}`, value: `${message.value}`, headers: { number: `${message.headers.number}` } };
      const place = `${member} ${came.key}`, waited = left.size;
      if (JSON.stringify(came) !== JSON.stringify(record(n))) return failed(new Error(`record ${n} came back as ${JSON.stringify(came)}`));
      if (!all.has(n) || last.get(place) >= n) return failed(new Error(`record ${n} of ${came.key} came to member ${member} after ${last.get(place)}`));
      last.set(place, n); left.delete(n); there.add(member);
      if (waited && !left.size) finish();
      if (there.size < members) await sleep(10); // Slow, so that the first one does not read everything before the others are there.
    };
    for (let member = 0; member < members; member++) {
      const consumer = kafka.consumer({ groupId });
      consumers.push(consumer);
      consumer.connect().then(() => consumer.subscribe({ topic, fromBeginning: true })).then(() => consumer.run({ eachMessage: eachMessage(member) })).catch(failed);
    }
  });
  await Promise.all(consumers.map((consumer) => consumer.disconnect()));
  check(there.size === members, `${there.size} of ${members} members have read something`);
}

async function lag() {
  const [{ partitions: confirmed }] = await admin.fetchOffsets({ groupId: group, topics: [topic] });
  const at = new Map(confirmed.map((p) => [p.partition, Math.max(Number(p.offset), 0)]));
  return (await admin.fetchTopicOffsets(topic)).reduce((sum, p) => sum + Number(p.high) - at.get(p.partition), 0);
}

console.log('kafkajs', JSON.parse(readFileSync(new URL('node_modules/kafkajs/package.json', import.meta.url))).version, 'Node');
await admin.connect();
console.log('make a topic');
await admin.createTopics({ topics: [{ topic, numPartitions: partitions, replicationFactor: 1 }] });
console.log('write');
await write(next(first));
for (const kind of ['GZIP', 'Snappy', 'LZ4', 'ZSTD']) {
  console.log('write', kind.toLowerCase());
  await write(next(each), CompressionTypes[kind]);
}
console.log('read in a group of two');
await read(Array.from({ length: written }, (_, n) => n), 2);
console.log('go on where the group was');
await sleep(50);
const moment = Date.now();
await sleep(50);
const more = next(some);
await write(more);
check(await lag() === some, `the group is ${await lag()} behind`);
await read(more, 1);
check(await lag() === 0, `the group is ${await lag()} behind`);
console.log('read from a time on');
await admin.setOffsets({ groupId: `${group}.time`, topic, partitions: await admin.fetchTopicOffsetsByTimestamp(topic, moment) });
await read(more, 1, `${group}.time`);
console.log('delete the topic');
await admin.deleteTopics({ topics: [topic] });
while ((await admin.listTopics()).includes(topic)) await sleep(50);
await admin.disconnect();
console.log('passed');
