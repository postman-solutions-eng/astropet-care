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
import { reflect } from '../mourning.ts';
import type { Stats } from '../stats.ts';
import { inEmergency, needsFromStatus, parseJson, parseNeedEvent, parseResult, parseStatus, slotOf } from './contract.ts';
import type { CareRequest, NeedKind, StatusSnapshot, TopicNames } from './contract.ts';

export interface KafkaTransport {
  connect(): Promise<void>;
  ensureTopics(names: string[], partitions: number): Promise<void>;
  // partition: the fleet gives each pet its own partition (its slot) on every topic.
  send(topic: string, key: string, value: string, headers?: Record<string, string>, partition?: number): Promise<void>;
  subscribe(
    topics: { topic: string; fromBeginning: boolean }[],
    onMessage: (topic: string, value: string | null, key: string | null) => Promise<void>,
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
// A hatch request that got no new egg in this long is sent again.
const HATCH_RETRY_MS = 10 * 60 * 1000;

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
  private hatchAskedAt = new Map<string, number>(); // dead pet id -> when Carebert last asked for a new egg
  private leftWaiting = new Set<string>(); // needs the round cap left for the next round: they go first among equals

  constructor(deps: BridgeDeps) {
    this.d = { ...deps, now: deps.now ?? Date.now, newId: deps.newId ?? randomUUID };
  }

  get isConnected(): boolean {
    return this.connected;
  }

  async start(): Promise<void> {
    this.reconcileDeath();
    void this.connectLoop();
  }

  private async connectLoop(): Promise<void> {
    const { transport, topics, log, cfg } = this.d;
    let delay = 2_000;
    while (!this.stopped) {
      try {
        await transport.connect();
        // Egbert owns the topics; ensuring them here only lets Carebert start first.
        await transport.ensureTopics([topics.needs, topics.care, topics.results], cfg.kafka.partitions);
        // Needs and results are live-only (replaying old needs would cause old
        // care); status is compacted and small, so read it from the start to know
        // the pet's latest state at startup.
        await transport.subscribe(
          [
            { topic: topics.needs, fromBeginning: false },
            { topic: topics.status, fromBeginning: true },
            { topic: topics.results, fromBeginning: false },
          ],
          (t, v, k) => this.onMessage(t, v, k),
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

  async onMessage(topic: string, value: string | null, key: string | null = null): Promise<void> {
    const { topics, stats, brain, log } = this.d;
    const parsed = parseJson(value);

    if (topic === topics.needs) {
      const need = parseNeedEvent(parsed);
      if (!need) {
        this.skipped++;
        log.warn('skipped a malformed need event');
        return;
      }
      this.endMourningIfNewPet(need.petId, need.generation, slotOf(need));
      const fresh = stats.recordNeed(need);
      if (need.need === 'dead') {
        this.mourn(need.petId, need.petName, need.generation, slotOf(need)); // the pet has passed: stop caring, reflect
        return;
      }
      if (!fresh) {
        this.skipped++; // seen before (a replay after a restart)
        return;
      }
      const age = this.d.now() - Date.parse(need.at);
      if (age > MAX_NEED_AGE_MS) {
        this.skipped++; // stale: it was announced long ago, rounds will cover what is still open
        return;
      }
      await this.attend(need.petId, need.need, need.severity, 'event', need.eventId, Date.parse(need.at), {
        asleep: need.asleep,
        sick: need.sick,
        emergency: inEmergency({ stage: need.stage, sick: need.sick, hunger: need.hearts.hunger, poop: need.poop }),
      }, slotOf(need));
      return;
    }

    if (topic === topics.status) {
      if (value === null) {
        // Tombstone: the pet's status record ended, which is how Egbert says he died.
        // The key is the pet's id. (Without one, it is the pet heard from last.)
        const last = stats.getStatus(key ?? undefined);
        if (last) this.mourn(last.petId, last.name, last.generation, slotOf(last));
        return;
      }
      const status = parseStatus(parsed);
      if (!status) {
        this.skipped++;
        return;
      }
      this.endMourningIfNewPet(status.petId, status.generation, slotOf(status));
      // A new pet in a slot replaces the one that lived there: forget the old one's cooldowns.
      const previous = stats.statusInSlot(slotOf(status));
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
      if (result.pet.stage === 'DEAD') {
        // Egbert answers care for a dead pet with stage DEAD: that is a death notice too.
        const last = stats.getStatus(result.petId);
        this.mourn(result.petId, last?.name ?? 'Egbert', last?.generation ?? 1, slotOf(last));
        return;
      }
      // A wake-up that worked: treat him now instead of waiting for the next round.
      if (result.action === 'lights_on' && result.applied && !result.pet.asleep) {
        const last = stats.getStatus(result.petId);
        const snap = { ...(last ?? {}), petId: result.petId, ...result.pet } as StatusSnapshot;
        await this.attendAll(snap, 'round');
      }
    }
  }

  // The consumer group resumes where it left off, so a death announced while
  // Carebert was down, or before it learned to mourn, is never replayed. The
  // database remembers it: any pet we know with a recorded death is mourned.
  private reconcileDeath(): void {
    for (const s of this.d.stats.allStatuses()) {
      if (this.d.stats.deadNeedAt(s.petId) !== null) this.mourn(s.petId, s.name, s.generation, slotOf(s));
    }
  }

  // The pet died: stop all care, and write down what my own numbers say I should do differently.
  private mourn(petId: string, name: string, generation: number, slot: number): void {
    const { stats, log } = this.d;
    if (stats.getMourning(petId)) return;
    const diedAt = stats.deadNeedAt(petId) ?? this.d.now();
    const lessons = reflect(name, stats.petFacts(petId, diedAt));
    stats.setMourning({ petId, name, generation, slot, diedAt, lessons });
    log.info('mourning', { petId, name, slot, lessons: lessons.length });
  }

  // A new egg hatching in the same slot ends that pet's mourning: a different pet of a
  // LATER generation. A different pet of the same generation (such as Postman's ghost
  // pets) is not him, and a pet in another slot is a different pet altogether.
  private endMourningIfNewPet(petId: string, generation: number, slot: number): void {
    for (const m of this.d.stats.allMourning()) {
      if (m.petId !== petId && m.slot === slot && generation > m.generation) {
        this.d.stats.clearMourning(m.petId);
        this.d.log.info('a new pet appeared in the slot, mourning ends', { petId, slot, mourned: m.petId });
      }
    }
  }

  private async attendAll(status: StatusSnapshot, source: 'event' | 'round'): Promise<void> {
    const state = { asleep: status.asleep, sick: status.sick, emergency: inEmergency(status) };
    for (const n of needsFromStatus(status)) {
      await this.attend(status.petId, n.need, n.severity, source, undefined, undefined, state, slotOf(status));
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
    state: { asleep: boolean; emergency: boolean; sick?: boolean },
    slot: number,
  ): Promise<boolean> {
    const { cfg, brain, stats, transport, topics, log } = this.d;
    if (!cfg.careEnabled) return false;
    if (stats.getMourning(petId)) return false; // he is gone: no more care
    const now = this.d.now();
    const decision = brain.decide(petId, need, severity, now, source, state);
    if (!decision) return false;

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
      // To the pet's own partition: only that pet reads it.
      await transport.send(topics.care, petId, JSON.stringify(req), { 'event-type': 'care', action: req.action, need }, slot);
      log.info('care sent', { action: req.action, need, source, slot });
      return true;
    } catch (err) {
      log.warn('could not send care', { err: String(err) });
      return false;
    }
  }

  // A death is mourned for cfg.mourningMs. After that Carebert asks for the next generation: a
  // 'hatch' care action on the dead pet's partition. When the new egg's status arrives, the
  // mourning ends by itself (endMourningIfNewPet). Asked again only if no answer came in a while.
  private async hatchAfterMourning(): Promise<void> {
    const { stats, cfg, transport, topics, log } = this.d;
    if (!cfg.careEnabled) return;
    const now = this.d.now();
    for (const m of stats.allMourning()) {
      if (now - m.diedAt < cfg.mourningMs) continue;
      if (now - (this.hatchAskedAt.get(m.petId) ?? 0) < HATCH_RETRY_MS) continue;
      const req: CareRequest = {
        actionId: this.d.newId(),
        action: 'hatch',
        petId: m.petId,
        reason: `${m.name} was mourned for ${Math.round(cfg.mourningMs / 60_000)} minutes`,
        by: cfg.name,
        at: new Date(now).toISOString(),
      };
      this.hatchAskedAt.set(m.petId, now);
      stats.recordAction({ actionId: req.actionId, need: 'dead', action: 'hatch', petId: m.petId, reason: req.reason, sentAt: now });
      try {
        await transport.send(topics.care, m.petId, JSON.stringify(req), { 'event-type': 'care', action: 'hatch', need: 'dead' }, m.slot);
        log.info('mourning is over, asked for a new egg', { petId: m.petId, name: m.name, slot: m.slot });
      } catch (err) {
        this.hatchAskedAt.delete(m.petId);
        log.warn('could not ask for a new egg', { err: String(err) });
      }
    }
  }

  // Walk the rounds: look at every pet we know and attend to what is open. With a
  // fleet, the worst trouble goes first and a round is capped (triage), so one bad
  // night for many pets cannot make a flood; what is left waits for the next round.
  async rounds(): Promise<void> {
    if (!this.connected) return;
    const { stats, cfg } = this.d;
    const open: { status: StatusSnapshot; need: NeedKind; severity: number; emergency: boolean }[] = [];
    for (const status of stats.allStatuses()) {
      if (status.stage === 'DEAD' || stats.getMourning(status.petId)) continue;
      if (stats.statusInSlot(slotOf(status))?.petId !== status.petId) continue; // an older pet of that slot
      const emergency = inEmergency(status);
      for (const n of needsFromStatus(status)) open.push({ status, need: n.need, severity: n.severity, emergency });
    }
    await this.hatchAfterMourning();
    const wait = (o: { status: StatusSnapshot; need: NeedKind }) => this.leftWaiting.has(`${o.status.petId}:${o.need}`);
    // Emergencies first; then whoever was left waiting last round (so a mild need is not starved
    // for ever by a long queue of worse ones); then the worst need.
    open.sort((a, b) => Number(b.emergency) - Number(a.emergency) || Number(wait(b)) - Number(wait(a)) || b.severity - a.severity);
    const waiting = new Set<string>();
    let sent = 0;
    for (const o of open) {
      if (sent >= cfg.maxCarePerRound) {
        waiting.add(`${o.status.petId}:${o.need}`);
        continue;
      }
      const state = { asleep: o.status.asleep, sick: o.status.sick, emergency: o.emergency };
      if (await this.attend(o.status.petId, o.need, o.severity, 'round', undefined, undefined, state, slotOf(o.status))) sent++;
    }
    this.leftWaiting = waiting;
  }
}
