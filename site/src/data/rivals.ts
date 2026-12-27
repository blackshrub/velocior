// What each system asks its users to accept, in the words of its own pages, read on 27 December 2026.
export interface Rival { name: string; version: string; accept: string; quote: string; link: string; page: string; here: string; kafka: boolean; seller?: string }

export const rivals: Rival[] = [
  { name: 'Apache Kafka', version: '4.4', accept: 'A record is confirmed before it is on disk, and the recommended settings leave the disk to the system.', quote: 'disable application fsync entirely', page: 'Kafka documentation, hardware and OS',
    link: 'https://github.com/apache/kafka/blob/4.4/docs/operations/hardware-and-os.md', here: 'On disk, then confirmed. One flush covers all partitions, so it stays fast.', kafka: true },
  { name: 'Confluent Platform', version: '8.4', accept: 'Access by role, audit logs, tiered storage and linked clusters need a licence, and it runs out.', quote: 'The software ceases to function after the license expires.', page: 'Confluent documentation, licenses',
    link: 'https://docs.confluent.io/platform/current/installation/license.html', here: 'One edition under the Apache License 2.0. There is no key that can expire.', kafka: true, seller: 'Confluent' },
  { name: 'Redpanda', version: '26.3', accept: 'Free up to a number of cores. The public repository is archived.', quote: 'up to 50 cores across your organization', page: 'Redpanda documentation, licensing',
    link: 'https://docs.redpanda.com/current/get-started/licensing/overview/', here: 'Any number of cores, and the code stays in the open.', kafka: true, seller: 'Redpanda' },
  { name: 'NATS JetStream', version: '2.15', accept: 'It confirms at once and flushes every two minutes. When Jepsen simulated power cuts, 131,418 of 930,005 messages were lost.', quote: 'defaults to 2 minutes', page: 'NATS documentation, sync_interval',
    link: 'https://docs.nats.io/learn/clustering/replication-and-r3', here: 'Power cuts are part of every test run, and no confirmed record may be missing.', kafka: false, seller: 'Synadia' },
  { name: 'Apache Pulsar', version: '5.0', accept: 'Three kinds of servers to run: brokers, bookies and a metadata store.', quote: 'At least 6 Linux machines or VMs', page: 'Pulsar documentation, bare metal',
    link: 'https://pulsar.apache.org/docs/next/deploy-bare-metal/', here: 'One program. It is ready 31 milliseconds after its first start.', kafka: false },
  { name: 'Apache Iggy', version: '0.10', accept: 'On one server, a message can be confirmed and still be nowhere but in the program.', quote: 'exist only in the server process’s memory', page: 'Iggy documentation, durability',
    link: 'https://github.com/apache/iggy-website/blob/main/content/docs-0.10/server/durability.mdx', here: 'A killed server loses nothing it has confirmed.', kafka: false },
  { name: 'WarpStream', version: '', accept: 'Its servers ask the maker’s cloud before they confirm. Without that connection they turn producers away.', quote: 'reject the Produce request by default', page: 'WarpStream documentation, ripcord',
    link: 'https://docs.warpstream.com/warpstream/kafka/advanced-agent-deployment-options/ripcord', here: 'Nothing outside of your own machine takes part.', kafka: true, seller: 'WarpStream' },
  { name: 'AutoMQ', version: '1.7', accept: 'The open edition waits for object storage. The faster storage is in the paid one.', quote: 'P99 600+ milliseconds', page: 'AutoMQ documentation, enterprise features',
    link: 'https://docs.automq.com/automq/what-is-automq/licensing-and-enterprise-features', here: 'One write path for everyone, and it is the fast one.', kafka: true, seller: 'AutoMQ' },
  { name: 'Aeron', version: '1.54', accept: 'Its archive leaves the disk to the system.', quote: 'which may mean some data loss in the event of a power failure', page: 'Aeron source, Archive.java',
    link: 'https://github.com/aeron-io/aeron/blob/1.54.4/aeron-archive/src/main/java/io/aeron/archive/Archive.java', here: 'On disk, then confirmed. That is the default.', kafka: false, seller: 'Aeron' },
  { name: 'ZeroMQ', version: '4.3', accept: 'It keeps nothing. Who is not there, or too slow, misses the message.', quote: 'blocking or dropping sent messages', page: 'ZeroMQ documentation, high water mark',
    link: 'https://github.com/zeromq/libzmq/blob/v4.3.5/doc/zmq_setsockopt.txt', here: 'Kept on disk for every reader who comes later.', kafka: false },
];
