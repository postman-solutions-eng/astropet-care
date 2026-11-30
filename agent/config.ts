// config.ts — the one place env vars become typed config.

function str(name: string, fallback: string): string {
  const raw = process.env[name];
  return raw === undefined || raw === '' ? fallback : raw;
}
function num(name: string, fallback: number): number {
  const raw = process.env[name];
  if (raw === undefined || raw === '') return fallback;
  const n = Number(raw);
  return Number.isFinite(n) ? n : fallback;
}
function bool(name: string, fallback: boolean): boolean {
  const raw = process.env[name];
  if (raw === undefined || raw === '') return fallback;
  return ['1', 'true', 'yes', 'on'].includes(raw.toLowerCase());
}

export interface Config {
  name: string; // how Carebert signs its care actions
  dataDir: string;
  dbPath: string;
  logLevel: string;
  kafka: {
    enabled: boolean;
    brokers: string[];
    ssl: boolean;
    sslVerify: boolean;
    username: string | undefined;
    password: string | undefined;
    clientId: string;
    groupId: string;
    topicPrefix: string;
    replicationFactor: number;
    partitions: number; // partitions per topic: one per pet in the fleet
  };
  careCooldownMs: number; // minimum time between two tries for the same need
  roundsIntervalMs: number; // how often Carebert walks the rounds
  mourningMs: number; // how long a death is mourned before Carebert asks for a new egg in that slot
  maxCarePerRound: number; // triage: at most this many care actions per round, the worst needs first
  careEnabled: boolean; // false = watch and count only, send no care
  gatewayUrl: string | undefined;
  gatewayApiKey: string | undefined;
  model: string;
  voiceMaxCallsPerHour: number;
  voiceCooldownMs: number;
}

export function loadConfig(): Config {
  const brokers = str('KAFKA_BROKERS', '')
    .split(',')
    .map((b) => b.trim())
    .filter(Boolean);
  const dataDir = str('DATA_DIR', '/data');
  return {
    name: str('CAREBERT_NAME', 'Carebert'),
    dataDir,
    dbPath: `${dataDir}/care.sqlite`,
    logLevel: str('LOG_LEVEL', 'info'),
    kafka: {
      enabled: bool('KAFKA_ENABLED', brokers.length > 0) && brokers.length > 0,
      brokers,
      ssl: bool('KAFKA_SSL', true),
      sslVerify: bool('KAFKA_SSL_VERIFY', false),
      username: process.env.KAFKA_USERNAME || undefined,
      password: process.env.KAFKA_PASSWORD || undefined,
      clientId: str('KAFKA_CLIENT_ID', `carebert-${str('ASTRO_AGENT_NAME', 'care')}`),
      groupId: str('KAFKA_GROUP_ID', 'carebert-watchers'),
      topicPrefix: str('KAFKA_TOPIC_PREFIX', ''),
      replicationFactor: num('KAFKA_REPLICATION_FACTOR', 1),
      partitions: num('KAFKA_PARTITIONS', 16),
    },
    careCooldownMs: num('CARE_COOLDOWN_MS', 30_000),
    roundsIntervalMs: num('ROUNDS_INTERVAL_MS', 120_000),
    maxCarePerRound: num('MAX_CARE_PER_ROUND', 12),
    mourningMs: Math.max(0, num('MOURNING_HOURS', 2)) * 3_600_000,
    careEnabled: bool('CARE_ENABLED', true),
    gatewayUrl: process.env.ASTRO_GATEWAY_URL,
    gatewayApiKey: process.env.ASTRO_GATEWAY_API_KEY,
    model: str('MODEL_DEFAULT', 'claude-haiku-4-5'),
    voiceMaxCallsPerHour: num('VOICE_MAX_CALLS_PER_HOUR', 60),
    voiceCooldownMs: num('VOICE_COOLDOWN_MS', 2000),
  };
}
