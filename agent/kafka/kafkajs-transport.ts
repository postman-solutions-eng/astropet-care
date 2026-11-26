// kafka/kafkajs-transport.ts — the real Kafka client behind KafkaTransport.
// kafkajs is pure JavaScript, so the Alpine image needs no native addons.

import { Kafka, Partitioners, logLevel } from 'kafkajs';
import type { Consumer, Producer } from 'kafkajs';

import type { Config } from '../config.ts';
import type { Logger } from '../log.ts';
import type { KafkaTransport } from './bridge.ts';

export class KafkaJsTransport implements KafkaTransport {
  private readonly kafka: Kafka;
  private producer: Producer | null = null;
  private consumer: Consumer | null = null;

  private readonly cfg: Config['kafka'];
  private readonly log: Logger;

  constructor(cfg: Config['kafka'], log: Logger) {
    this.cfg = cfg;
    this.log = log;
    this.kafka = new Kafka({
      clientId: cfg.clientId,
      brokers: cfg.brokers,
      // The demo broker's certificate is self-signed: verification is off unless
      // KAFKA_SSL_VERIFY=true. Not for anything real.
      ssl: cfg.ssl ? { rejectUnauthorized: cfg.sslVerify } : false,
      sasl: cfg.username && cfg.password ? { mechanism: 'plain', username: cfg.username, password: cfg.password } : undefined,
      logLevel: logLevel.WARN,
      retry: { retries: 8, initialRetryTime: 300 },
    });
  }

  async connect(): Promise<void> {
    this.producer = this.kafka.producer({ allowAutoTopicCreation: false, createPartitioner: Partitioners.DefaultPartitioner });
    await this.producer.connect();
  }

  async ensureTopics(names: string[], partitions: number): Promise<void> {
    const admin = this.kafka.admin();
    await admin.connect();
    try {
      await admin.createTopics({
        waitForLeaders: true,
        topics: names.map((topic) => ({
          topic,
          numPartitions: partitions,
          replicationFactor: this.cfg.replicationFactor,
          configEntries: [{ name: 'retention.ms', value: String(72 * 3600 * 1000) }],
        })),
      });
      // A topic that already exists keeps its partition count; grow it to the fleet size (never shrinks).
      const meta = await admin.fetchTopicMetadata({ topics: names });
      const grow = meta.topics.filter((x) => x.partitions.length < partitions).map((x) => ({ topic: x.name, count: partitions }));
      if (grow.length > 0) await admin.createPartitions({ topicPartitions: grow });
    } finally {
      await admin.disconnect();
    }
  }

  async send(topic: string, key: string, value: string, headers?: Record<string, string>, partition?: number): Promise<void> {
    if (!this.producer) throw new Error('producer not connected');
    await this.producer.send({
      topic,
      acks: -1,
      messages: [{ key, value, headers, ...(partition !== undefined ? { partition } : {}) }],
    });
  }

  async subscribe(
    topics: { topic: string; fromBeginning: boolean }[],
    onMessage: (topic: string, value: string | null, key: string | null) => Promise<void>,
  ): Promise<void> {
    this.consumer = this.kafka.consumer({ groupId: this.cfg.groupId });
    await this.consumer.connect();
    for (const t of topics) await this.consumer.subscribe({ topic: t.topic, fromBeginning: t.fromBeginning });
    await this.consumer.run({
      eachMessage: async ({ topic, message }) => {
        try {
          await onMessage(topic, message.value ? message.value.toString('utf8') : null, message.key ? message.key.toString('utf8') : null);
        } catch (err) {
          this.log.error('message handler failed', { topic, err: String(err) });
        }
      },
    });
  }

  async disconnect(): Promise<void> {
    await this.consumer?.disconnect();
    await this.producer?.disconnect();
    this.consumer = null;
    this.producer = null;
  }
}
