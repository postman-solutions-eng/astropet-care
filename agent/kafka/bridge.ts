// kafka/bridge.ts — Carebert's Kafka side. It watches Egbert's needs, status and
// care results, answers needs with care actions, and walks regular rounds so a
// need that was missed (or that outlived its action) still gets attention.
//
// Like Egbert's bridge it never throws into the process: a broker outage is
// logged and retried.

import { randomUUID } from 'node:crypto';

import type { Brain } from '../brain.ts';
import type { Config } from '../config.ts';
import type { Logger } from '../log.ts';
import type { Stats } from '../stats.ts';
import { needsFromStatus, parseJson, parseNeedEvent, parseResult, parseStatus } from './contract.ts';
import type { CareRequest, NeedKind, TopicNames } from './contract.ts';

export interface KafkaTransport {
  connect(): Promise<void>;
  ensureTopics(names: string[]): Promise<void>;
  send(topic: string, key: string, value: string, headers?: Record<string, string>): Promise<void>;
  subscribe(
    topics: { topic: string; fromBeginning: boolean }[],
    onMessage: (topic: string, value: string | null) => Promise<void>,
  ): Promise<void>;
  disconnect(): Promise<void>;
}

export interface BridgeDeps {
  cfg: Config;
  topics: TopicNames;
  stats: Stats;
  brain: Brain;
  transport: KafkaTransport;
  log: Logger;
  now?: () => number;
  newId?: () => string;
}

// A need announced longer ago than this is not acted on when it is read.
const MAX_NEED_AGE_MS = 10 * 60 * 1000;

export function resolveTopics(base: TopicNames, prefix: string): TopicNames {
  return {
    needs: `${prefix}${base.needs}`,
    care: `${prefix}${base.care}`,
    results: `${prefix}${base.results}`,
    status: `${prefix}${base.status}`,
  };
}

export class CareBridge {
  private readonly d: Required<Omit<BridgeDeps, never>>;
  private timer: ReturnType<typeof setInterval> | null = null;
  private stopped = false;
  private connected = false;
  skipped = 0; // malformed or duplicate records ignored, shown in chat

  constructor(deps: BridgeDeps) {
    this.d = { ...deps, now: deps.now ?? Date.now, newId: deps.newId ?? randomUUID };
  }

  get isConnected(): boolean {
    return this.connected;
  }

  async start(): Promise<void> {
    void this.connectLoop();
  }

  private async connectLoop(): Promise<void> {
    const { transport, topics, log, cfg } = this.d;
    let delay = 2_000;
    while (!this.stopped) {
      try {
        await transport.connect();
        // Egbert owns the topics; ensuring them here only lets Carebert start first.
        await transport.ensureTopics([topics.needs, topics.care, topics.results]);
        // Needs and results are live-only (replaying old needs would cause old
        // care); status is compacted and small, so read it from the start to know
        // the pet's latest state at startup.
        await transport.subscribe(
          [
            { topic: topics.needs, fromBeginning: false },
            { topic: topics.status, fromBeginning: true },
            { topic: topics.results, fromBeginning: false },
          ],
          (t, v) => this.onMessage(t, v),
        );
        if (this.stopped) return;
        this.connected = true;
        log.info('carebert connected to kafka', { brokers: cfg.kafka.brokers, topics });
        break;
      } catch (err) {
        this.connected = false;
        log.warn('kafka connect failed, retrying', { err: String(err), inMs: delay });
        await new Promise((r) => setTimeout(r, delay));
        delay = Math.min(delay * 2, 30_000);
      }
    }
    if (this.stopped) return;
    this.timer = setInterval(() => void this.rounds(), cfg.roundsIntervalMs);
  }

  async stop(): Promise<void> {
    this.stopped = true;
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
    try {
      await this.d.transport.disconnect();
    } catch {
      /* ignore */
    }
    this.connected = false;
  }

  async onMessage(topic: string, value: string | null): Promise<void> {
    const { topics, stats, brain, log } = this.d;
    const parsed = parseJson(value);

    if (topic === topics.needs) {
      const need = parseNeedEvent(parsed);
      if (!need) {
        this.skipped++;
        log.warn('skipped a malformed need event');
        return;
      }
      if (!stats.recordNeed(need)) {
        this.skipped++; // seen before (a replay after a restart)
        return;
      }
      const age = this.d.now() - Date.parse(need.at);
      if (age > MAX_NEED_AGE_MS) {
        this.skipped++; // stale: it was announced long ago, rounds will cover what is still open
        return;
      }
      await this.attend(need.petId, need.need, need.severity, 'event', need.eventId, Date.parse(need.at));
      return;
    }

    if (topic === topics.status) {
      if (value === null) return; // tombstone: the pet died, nothing to remember
      const status = parseStatus(parsed);
      if (!status) {
        this.skipped++;
        return;
      }
      const previous = stats.getStatus();
      if (previous && previous.petId !== status.petId) brain.forgetPet(previous.petId);
      stats.setStatus(status);
      return;
    }

    if (topic === topics.results) {
      const result = parseResult(parsed);
      if (!result) {
        this.skipped++;
        return;
      }
      stats.recordResult(result, this.d.now());
    }
  }

  // Answer one need: decide, record, send.
  private async attend(
    petId: string,
    need: NeedKind,
    severity: number,
    source: 'event' | 'round',
    needEventId: string | undefined,
    needAt: number | undefined,
  ): Promise<void> {
    const { cfg, brain, stats, transport, topics, log } = this.d;
    if (!cfg.careEnabled) return;
    const now = this.d.now();
    const decision = brain.decide(petId, need, severity, now, source);
    if (!decision) return;

    const req: CareRequest = {
      actionId: this.d.newId(),
      action: decision.action,
      petId,
      needEventId,
      reason: decision.reason,
      by: cfg.name,
      at: new Date(now).toISOString(),
    };
    stats.recordAction({ actionId: req.actionId, need, needEventId, action: req.action, petId, reason: req.reason, sentAt: now, needAt });
    try {
      await transport.send(topics.care, petId, JSON.stringify(req), { 'event-type': 'care', action: req.action, need });
      log.info('care sent', { action: req.action, need, source });
    } catch (err) {
      log.warn('could not send care', { err: String(err) });
    }
  }

  // Walk the rounds: look at the last status we know and attend to what is open.
  async rounds(): Promise<void> {
    if (!this.connected) return;
    const status = this.d.stats.getStatus();
    if (!status || status.stage === 'DEAD') return;
    for (const n of needsFromStatus(status)) {
      await this.attend(status.petId, n.need, n.severity, 'round', undefined, undefined);
    }
  }
}
