// agent/index.ts — Carebert's entrypoint.

import { Brain } from './brain.ts';
import { CareChat } from './chat.ts';
import { loadConfig } from './config.ts';
import { CareBridge, resolveTopics } from './kafka/bridge.ts';
import { DEFAULT_TOPICS } from './kafka/contract.ts';
import { KafkaJsTransport } from './kafka/kafkajs-transport.ts';
import { createLogger } from './log.ts';
import { GatewayVoice } from './voice.ts';
import { Stats } from './stats.ts';
import { startMessaging } from './transport/messaging.ts';

async function main(): Promise<void> {
  const cfg = loadConfig();
  const log = createLogger(cfg.logLevel);
  log.info('carebert starting', { name: cfg.name, kafka: cfg.kafka.enabled, care: cfg.careEnabled });

  const stats = new Stats(cfg.dbPath);
  const brain = new Brain(cfg.careCooldownMs);

  let bridge: CareBridge | null = null;
  if (cfg.kafka.enabled) {
    bridge = new CareBridge({
      cfg,
      topics: resolveTopics(DEFAULT_TOPICS, cfg.kafka.topicPrefix),
      stats,
      brain,
      transport: new KafkaJsTransport(cfg.kafka, log),
      log,
    });
    await bridge.start();
  } else {
    log.warn('kafka is disabled (set KAFKA_BROKERS): Carebert can only chat');
  }

  const chat = new CareChat(stats, {
    name: cfg.name,
    kafkaConnected: () => bridge?.isConnected ?? false,
    careEnabled: cfg.careEnabled,
    voice: new GatewayVoice({
      gatewayUrl: cfg.gatewayUrl,
      apiKey: cfg.gatewayApiKey,
      model: cfg.model,
      maxCallsPerHour: cfg.voiceMaxCallsPerHour,
      cooldownMs: cfg.voiceCooldownMs,
      log,
    }),
  });
  startMessaging(chat, log);

  const shutdown = async (signal: string) => {
    log.info('shutting down', { signal });
    await bridge?.stop();
    try {
      stats.close();
    } catch {
      /* ignore */
    }
    process.exit(0);
  };
  process.on('SIGTERM', () => void shutdown('SIGTERM'));
  process.on('SIGINT', () => void shutdown('SIGINT'));
}

main().catch((err) => {
  console.error('[error] fatal startup error', err);
  process.exit(1);
});
