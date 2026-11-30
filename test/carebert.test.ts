import { test } from 'node:test';
import assert from 'node:assert/strict';

import { ACTION_FOR_NEED, Brain } from '../agent/brain.ts';
import { CareChat } from '../agent/chat.ts';
import type { Config } from '../agent/config.ts';
import { CareBridge, resolveTopics } from '../agent/kafka/bridge.ts';
import type { KafkaTransport } from '../agent/kafka/bridge.ts';
import { DEFAULT_TOPICS, needsFromStatus } from '../agent/kafka/contract.ts';
import type { NeedEvent, StatusSnapshot } from '../agent/kafka/contract.ts';
import { createLogger } from '../agent/log.ts';
import { Stats } from '../agent/stats.ts';

const T0 = Date.UTC(2026, 0, 1, 9, 0, 0);
const topics = resolveTopics(DEFAULT_TOPICS, '');

function need(over: Partial<NeedEvent> = {}): NeedEvent {
  return {
    eventId: 'e1',
    petId: 'p1',
    petName: 'Egbert',
    generation: 1,
    need: 'hungry',
    severity: 2,
    hearts: { hunger: 1, happiness: 3 },
    poop: 0,
    sick: false,
    asleep: false,
    lightOn: true,
    stage: 'CHILD',
    tick: 10,
    reminder: false,
    at: new Date(T0).toISOString(),
    ...over,
  };
}

function status(over: Partial<StatusSnapshot> = {}): StatusSnapshot {
  return {
    petId: 'p1',
    name: 'Egbert',
    generation: 1,
    stage: 'CHILD',
    breed: null,
    hunger: 4,
    happiness: 4,
    discipline: 10,
    weight: 12,
    poop: 0,
    sick: false,
    asleep: false,
    lightOn: true,
    ageTicks: 100,
    at: new Date(T0).toISOString(),
    ...over,
  };
}

class FakeTransport implements KafkaTransport {
  sent: { topic: string; key: string; value: string; headers?: Record<string, string>; partition?: number }[] = [];
  partitionsEnsured = 0;
  handler: ((topic: string, value: string | null, key: string | null) => Promise<void>) | null = null;
  subscriptions: { topic: string; fromBeginning: boolean }[] = [];
  async connect() {}
  async ensureTopics(_names: string[], partitions: number) {
    this.partitionsEnsured = partitions;
  }
  async send(topic: string, key: string, value: string, headers?: Record<string, string>, partition?: number) {
    this.sent.push({ topic, key, value, headers, partition });
  }
  async subscribe(t: { topic: string; fromBeginning: boolean }[], fn: (topic: string, value: string | null, key: string | null) => Promise<void>) {
    this.subscriptions = t;
    this.handler = fn;
  }
  async disconnect() {}
}

function cfg(over: Partial<Config> = {}): Config {
  return {
    name: 'Carebert',
    dataDir: '/tmp',
    dbPath: ':memory:',
    logLevel: 'error',
    kafka: { enabled: true, brokers: ['x:1'], ssl: false, sslVerify: false, username: undefined, password: undefined, clientId: 't', groupId: 'g', topicPrefix: '', replicationFactor: 1, partitions: 16 },
    careCooldownMs: 30_000,
    roundsIntervalMs: 3_600_000,
    maxCarePerRound: 12,
    mourningMs: 2 * 3_600_000,
    careEnabled: true,
    gatewayUrl: undefined,
    gatewayApiKey: undefined,
    model: 'test',
    voiceMaxCallsPerHour: 60,
    voiceCooldownMs: 0,
    ...over,
  };
}

async function harness(over: Partial<Config> = {}) {
  let clock = T0;
  let n = 0;
  const stats = new Stats(':memory:');
  const transport = new FakeTransport();
  const c = cfg(over);
  const bridge = new CareBridge({
    cfg: c,
    topics,
    stats,
    brain: new Brain(c.careCooldownMs),
    transport,
    log: createLogger('error'),
    now: () => clock,
    newId: () => `act-${++n}`,
  });
  await bridge.start();
  await new Promise((r) => setTimeout(r, 20));
  return {
    stats,
    transport,
    bridge,
    advance: (ms: number) => (clock += ms),
    deliver: (topic: string, value: unknown | null, key: string | null = null) =>
      transport.handler!(topic, value === null ? null : typeof value === 'string' ? value : JSON.stringify(value), key),
    cleanup: async () => {
      await bridge.stop();
      stats.close();
    },
  };
}

// --- brain ------------------------------------------------------------------

test('every need but death has an answer', () => {
  assert.equal(ACTION_FOR_NEED.hungry, 'feed');
  assert.equal(ACTION_FOR_NEED.bored, 'play');
  assert.equal(ACTION_FOR_NEED.dirty, 'clean');
  assert.equal(ACTION_FOR_NEED.sick, 'medicine');
  assert.equal(ACTION_FOR_NEED.sleepy, 'lights_off');
  assert.equal(ACTION_FOR_NEED.dead, null);
});

test('a sick pet is offered a snack, not a game', () => {
  const b = new Brain(30_000);
  assert.equal(b.decide('p1', 'bored', 1, T0, 'event', { asleep: false, emergency: false, sick: true })?.action, 'snack');
});

test('the brain waits out its cooldown per pet and need, and forgets a pet on request', () => {
  const b = new Brain(30_000);
  assert.equal(b.decide('p1', 'hungry', 2, T0, 'event')?.action, 'feed');
  assert.equal(b.decide('p1', 'hungry', 2, T0 + 10_000, 'event'), null, 'too soon');
  assert.equal(b.decide('p1', 'bored', 1, T0 + 10_000, 'event')?.action, 'play', 'another need is independent');
  assert.equal(b.decide('p1', 'hungry', 3, T0 + 31_000, 'round')?.action, 'feed', 'after the cooldown');
  assert.equal(b.decide('p1', 'dead', 3, T0, 'event'), null, 'nothing to do for the dead');
  b.forgetPet('p1');
  assert.ok(b.decide('p1', 'hungry', 2, T0 + 32_000, 'event'));
});

test('a status snapshot implies the same needs Egbert would announce', () => {
  assert.deepEqual(needsFromStatus(status()), []);
  assert.deepEqual(needsFromStatus(status({ hunger: 0, poop: 4, sick: true })).map((n) => n.need).sort(), ['dirty', 'hungry', 'sick']);
  assert.deepEqual(needsFromStatus(status({ stage: 'DEAD' })), [{ need: 'dead', severity: 3 }]);
  assert.deepEqual(needsFromStatus(status({ stage: 'EGG', hunger: 0 })), []);
});

// --- bridge -----------------------------------------------------------------

test('Carebert reads status from the beginning but needs and results only live', async () => {
  const h = await harness();
  try {
    const sub = Object.fromEntries(h.transport.subscriptions.map((s) => [s.topic, s.fromBeginning]));
    assert.deepEqual(sub, { 'egbert.needs': false, 'egbert.status': true, 'egbert.care-results': false });
  } finally {
    await h.cleanup();
  }
});

test('a need event is answered with a care action that points back at it', async () => {
  const h = await harness();
  try {
    await h.deliver(topics.needs, need());
    assert.equal(h.transport.sent.length, 1);
    const sent = h.transport.sent[0]!;
    assert.equal(sent.topic, 'carebert.care');
    assert.equal(sent.key, 'p1');
    assert.equal(sent.headers!.action, 'feed');
    const care = JSON.parse(sent.value);
    assert.equal(care.action, 'feed');
    assert.equal(care.needEventId, 'e1');
    assert.equal(care.petId, 'p1');
    assert.equal(care.by, 'Carebert');
    assert.equal(care.actionId, 'act-1');
  } finally {
    await h.cleanup();
  }
});

test('a replayed or reminded need inside the cooldown does not cause a second action', async () => {
  const h = await harness();
  try {
    await h.deliver(topics.needs, need());
    await h.deliver(topics.needs, need()); // the same event again: seen before
    await h.deliver(topics.needs, need({ eventId: 'e2', reminder: true })); // a reminder, within the cooldown
    assert.equal(h.transport.sent.length, 1);
    h.advance(31_000);
    await h.deliver(topics.needs, need({ eventId: 'e3', reminder: true, at: new Date(T0 + 31_000).toISOString() }));
    assert.equal(h.transport.sent.length, 2, 'after the cooldown a reminder is answered');
  } finally {
    await h.cleanup();
  }
});

test('stale needs are ignored, and malformed records are counted, not fatal', async () => {
  const h = await harness();
  try {
    await h.deliver(topics.needs, need({ eventId: 'old', at: new Date(T0 - 3_600_000).toISOString() }));
    await h.deliver(topics.needs, 'not json');
    await h.deliver(topics.needs, { eventId: 'x' });
    await h.deliver(topics.status, { nope: true });
    assert.equal(h.transport.sent.length, 0);
    assert.equal(h.bridge.skipped, 4);
  } finally {
    await h.cleanup();
  }
});

test('the dead cannot be cared for, and care can be switched off', async () => {
  const h = await harness();
  try {
    await h.deliver(topics.needs, need({ eventId: 'd', need: 'dead', severity: 3 }));
    assert.equal(h.transport.sent.length, 0);
  } finally {
    await h.cleanup();
  }
  const off = await harness({ careEnabled: false });
  try {
    await off.deliver(topics.needs, need());
    assert.equal(off.transport.sent.length, 0);
    assert.equal(off.stats.summary().needsSeen, 1, 'still counted');
  } finally {
    await off.cleanup();
  }
});

test('results are matched to their action and show up in the statistics', async () => {
  const h = await harness();
  try {
    await h.deliver(topics.needs, need());
    h.advance(250);
    await h.deliver(topics.results, {
      actionId: 'act-1', petId: 'p1', action: 'feed', applied: true, outcome: 'OK',
      pet: { stage: 'CHILD', hunger: 4, happiness: 3, poop: 0, sick: false, asleep: false, lightOn: true },
      at: new Date(T0 + 250).toISOString(),
    });
    const s = h.stats.summary();
    assert.equal(s.needsSeen, 1);
    assert.equal(s.actionsSent, 1);
    assert.equal(s.resultsReceived, 1);
    assert.equal(s.helped, 1);
    assert.deepEqual(s.byAction, { feed: 1 });
    assert.deepEqual(s.byOutcome, { OK: 1 });
    assert.equal(s.avgRoundTripMs, 250);
    assert.equal(s.avgReactionMs, 0);
  } finally {
    await h.cleanup();
  }
});

test('rounds attend to what the last known status says is open', async () => {
  const h = await harness();
  try {
    await h.deliver(topics.status, status({ hunger: 0, poop: 3 }));
    await h.bridge.rounds();
    const actions = h.transport.sent.map((s) => s.headers!.action).sort();
    assert.deepEqual(actions, ['clean', 'feed']);
    const care = JSON.parse(h.transport.sent[0]!.value);
    assert.equal(care.needEventId, undefined, 'rounds answer a status, not an event');
  } finally {
    await h.cleanup();
  }
});

// --- chat -------------------------------------------------------------------

test('chat reports statistics from the database, and helps when it does not understand', async () => {
  const h = await harness();
  try {
    const chat = new CareChat(h.stats, { name: 'Carebert', kafkaConnected: () => h.bridge.isConnected, careEnabled: true, now: () => T0 + 60_000 });
    assert.match(await chat.handle('stats'), /Nothing to report yet/);

    await h.deliver(topics.status, status({ hunger: 1 }));
    await h.deliver(topics.needs, need({ plea: 'I have not eaten since the Cretaceous.' }));
    await h.deliver(topics.results, {
      actionId: 'act-1', petId: 'p1', action: 'feed', applied: true, outcome: 'OK', message: 'Finally. Nom. Do not tell the others.',
      pet: { stage: 'CHILD', hunger: 4, happiness: 3, poop: 0, sick: false, asleep: false, lightOn: true },
      at: new Date(T0).toISOString(),
    });

    const stats = await chat.handle('give me the stats');
    assert.match(stats, /Needs I have seen: 1/);
    assert.match(stats, /Care actions sent: 1 \(feed 1\)/);
    assert.match(stats, /Actions that clearly helped \(outcome OK\): 1/);

    assert.match(await chat.handle('how is egbert?'), /Egbert\*\* · generation 1/);
    assert.match(await chat.handle('how is egbert?'), /Cretaceous/, 'quotes his latest plea');
    assert.match(await chat.handle('needs'), /hungry \(severity 2\) — I answer with feed/);
    assert.match(await chat.handle('what did you do lately'), /feed for hungry → OK/);
    assert.match(await chat.handle('what did you do lately'), /Egbert: “Finally\. Nom/, 'quotes his reply');
    assert.match(await chat.handle('what do you take care of?'), /hungry → feed/);
    assert.match(await chat.handle('blah'), /I'm Carebert/);
  } finally {
    await h.cleanup();
  }
});

// --- sleeping, emergencies, death ---------------------------------------------

const resultFor = (over: Record<string, unknown>) => ({
  actionId: 'x', petId: 'p1', action: 'medicine', applied: true, outcome: 'OK',
  pet: { stage: 'ADULT', hunger: 3, happiness: 3, poop: 0, sick: true, asleep: false, lightOn: true },
  at: new Date(T0).toISOString(),
  ...over,
});

test('a sleeping pet in an emergency is woken with the light, not offered medicine it must refuse', async () => {
  const h = await harness();
  try {
    await h.deliver(topics.needs, need({ eventId: 'b', need: 'bored', severity: 3, asleep: true, lightOn: false, sick: true, stage: 'ADULT' }));
    await h.deliver(topics.needs, need({ eventId: 's', need: 'sick', severity: 3, asleep: true, lightOn: false, sick: true, stage: 'ADULT' }));
    await h.deliver(topics.needs, need({ eventId: 'z', need: 'sleepy', severity: 1, asleep: true, lightOn: true, sick: true, stage: 'ADULT' }));
    const sent = h.transport.sent.map((s) => JSON.parse(s.value));
    assert.deepEqual(sent.map((c) => c.action), ['lights_on'], 'one wake-up; no snack, no medicine, no lights_off');
    assert.match(sent[0].reason, /emergency wake-up: sick/);
    assert.equal(sent[0].needEventId, 's');
  } finally {
    await h.cleanup();
  }
});

test('once the wake-up worked, the treatment follows straight away', async () => {
  const h = await harness();
  try {
    await h.deliver(topics.status, status({ stage: 'ADULT', sick: true, asleep: true, lightOn: false }));
    await h.deliver(topics.needs, need({ need: 'sick', severity: 3, asleep: true, sick: true, stage: 'ADULT' }));
    assert.equal(h.transport.sent.length, 1);
    await h.deliver(topics.results, resultFor({ actionId: 'act-1', action: 'lights_on' }));
    const actions = h.transport.sent.map((s) => s.headers!.action);
    assert.deepEqual(actions, ['lights_on', 'medicine']);
  } finally {
    await h.cleanup();
  }
});

test('a sleeping pet that is merely bored or hungry is left to sleep; a sleepy one gets its light dimmed', async () => {
  const h = await harness();
  try {
    await h.deliver(topics.needs, need({ eventId: 'b', need: 'bored', severity: 3, asleep: true, stage: 'ADULT' }));
    await h.deliver(topics.needs, need({ eventId: 'h', need: 'hungry', severity: 2, asleep: true, stage: 'ADULT', hearts: { hunger: 1, happiness: 3 } }));
    assert.equal(h.transport.sent.length, 0);
    await h.deliver(topics.needs, need({ eventId: 'z', need: 'sleepy', severity: 1, asleep: true, lightOn: true, stage: 'ADULT' }));
    assert.deepEqual(h.transport.sent.map((s) => s.headers!.action), ['lights_off']);
  } finally {
    await h.cleanup();
  }
});

test('when the pet dies Carebert stops caring, mourns, and learns from its own numbers', async () => {
  const h = await harness();
  try {
    // Medicine bounced off a sick pet five times (the result says he was asleep) before he died.
    await h.deliver(topics.status, status({ stage: 'ADULT', sick: true, asleep: false }));
    await h.deliver(topics.needs, need({ eventId: 's', need: 'sick', severity: 3, sick: true, asleep: false, stage: 'ADULT' }));
    for (let i = 0; i < 5; i++) {
      h.advance(60_000);
      await h.bridge.rounds();
      await h.deliver(topics.results, resultFor({ actionId: `act-${i + 2}`, applied: false, outcome: 'IGNORED' }));
    }
    const before = h.transport.sent.length;
    assert.ok(before >= 2);

    h.advance(60_000);
    await h.deliver(topics.needs, need({ eventId: 'dead', need: 'dead', severity: 3, stage: 'DEAD', at: new Date(T0 + 6 * 60_000).toISOString() }));
    const m = h.stats.getMourning();
    assert.equal(m?.petId, 'p1');
    assert.ok(m!.lessons.some((l) => /never tried to wake him/.test(l)));
    assert.ok(m!.lessons.some((l) => /none of my \d+ medicine/.test(l)));

    // No care, neither from rounds nor from late events, and the tombstone changes nothing.
    h.advance(10 * 60_000);
    await h.bridge.rounds();
    await h.deliver(topics.needs, need({ eventId: 'late', need: 'hungry', severity: 3, at: new Date(T0 + 11 * 60_000).toISOString() }));
    await h.deliver(topics.status, null);
    assert.equal(h.transport.sent.length, before);

    const chat = new CareChat(h.stats, { name: 'Carebert', kafkaConnected: () => true, careEnabled: true, now: () => T0 + 20 * 60_000 });
    assert.match(await chat.handle('status'), /mourning \*\*?Egbert|mourning Egbert/);
    assert.match(await chat.handle('what did you learn'), /switch the light on first/);
    assert.match(await chat.handle('needs'), /needs nothing any more/);
  } finally {
    await h.cleanup();
  }
});

test('the end of the status record alone is enough to start mourning, and a new pet ends it', async () => {
  const h = await harness();
  try {
    await h.deliver(topics.status, status());
    await h.deliver(topics.status, null);
    assert.equal(h.stats.getMourning()?.name, 'Egbert');
    // replaying the same pet's snapshot at startup does not end it
    await h.deliver(topics.status, status());
    assert.equal(h.stats.getMourning()?.petId, 'p1');
    // another pet of the same generation (a ghost) is not a new egg
    await h.deliver(topics.needs, need({ petId: 'ghost-1', eventId: 'g1', need: 'bored', severity: 1 }));
    assert.equal(h.stats.getMourning()?.petId, 'p1');
    // a new egg hatches
    await h.deliver(topics.status, status({ petId: 'p2', generation: 2, stage: 'EGG' }));
    assert.equal(h.stats.getMourning(), null);
    await h.deliver(topics.needs, need({ petId: 'p2', eventId: 'n1', need: 'hungry', severity: 3, generation: 2 }));
    const toNewPet = h.transport.sent.filter((x) => x.key === 'p2');
    assert.equal(toNewPet.length, 1, 'care resumes for the new pet');
  } finally {
    await h.cleanup();
  }
});

// --- voice ----------------------------------------------------------------------

import type { CareVoice, VoiceRequest } from '../agent/voice.ts';
import { GatewayVoice, systemPrompt } from '../agent/voice.ts';

function fakeVoice(reply: string | null | Error) {
  const calls: VoiceRequest[] = [];
  const voice: CareVoice = {
    async say(req) {
      calls.push(req);
      if (reply instanceof Error) throw reply;
      return reply;
    },
  };
  return { voice, calls };
}

test('with a voice, a status answer is a spoken line above the unchanged facts', async () => {
  const h = await harness();
  try {
    await h.deliver(topics.status, status({ hunger: 1 }));
    const { voice, calls } = fakeVoice('He is peckish, and I am on it.');
    const chat = new CareChat(h.stats, { name: 'Carebert', kafkaConnected: () => true, careEnabled: true, now: () => T0 + 60_000, voice });
    const plain = await new CareChat(h.stats, { name: 'Carebert', kafkaConnected: () => true, careEnabled: true, now: () => T0 + 60_000 }).handle('status');
    const spoken = await chat.handle('status');
    assert.equal(spoken, `He is peckish, and I am on it.\n\n${plain}`, 'the facts are exactly the deterministic answer');
    assert.equal(calls[0]!.topic, 'status');
    assert.match(calls[0]!.facts, /hunger 1\/4/);
  } finally {
    await h.cleanup();
  }
});

test('free talk gets a spoken answer plus the status; without a voice it gets the help list', async () => {
  const h = await harness();
  try {
    await h.deliver(topics.status, status());
    const { voice, calls } = fakeVoice('Nothing new, which is how I like it.');
    const chat = new CareChat(h.stats, { name: 'Carebert', kafkaConnected: () => true, careEnabled: true, now: () => T0, voice });
    const out = await chat.handle('tell me a joke');
    assert.match(out, /^Nothing new/);
    assert.match(out, /Egbert\*\* · generation 1/);
    assert.equal(calls[0]!.topic, 'talk');
    assert.equal(calls[0]!.userText, 'tell me a joke');

    const mute = fakeVoice(null).voice;
    const quiet = new CareChat(h.stats, { name: 'Carebert', kafkaConnected: () => true, careEnabled: true, now: () => T0, voice: mute });
    assert.match(await quiet.handle('tell me a joke'), /I'm Carebert/);
  } finally {
    await h.cleanup();
  }
});

test('a voice that fails never breaks an answer', async () => {
  const h = await harness();
  try {
    await h.deliver(topics.status, status());
    const chat = new CareChat(h.stats, { name: 'Carebert', kafkaConnected: () => true, careEnabled: true, now: () => T0, voice: fakeVoice(new Error('boom')).voice });
    assert.match(await chat.handle('status'), /Egbert\*\* · generation 1/);
  } finally {
    await h.cleanup();
  }
});

test('while mourning, the voice is given the lessons and the mourning prompt', async () => {
  const h = await harness();
  try {
    await h.deliver(topics.status, status());
    await h.deliver(topics.status, null);
    const { voice, calls } = fakeVoice('I should have done better.');
    const chat = new CareChat(h.stats, { name: 'Carebert', kafkaConnected: () => true, careEnabled: true, now: () => T0 + 60_000, voice });
    const out = await chat.handle('how is he?');
    assert.match(out, /^I should have done better\./);
    assert.match(out, /I am mourning Egbert/);
    assert.match(calls[0]!.facts, /DIED/);
    assert.match(calls[0]!.facts, /MY LESSONS/);
    assert.match(systemPrompt('mourning'), /in mourning/);
    assert.doesNotMatch(systemPrompt('status'), /in mourning/);
  } finally {
    await h.cleanup();
  }
});

test('the gateway voice stays silent when unconfigured or over its hourly cap, without calling out', async () => {
  const log = createLogger('error');
  const none = new GatewayVoice({ gatewayUrl: undefined, apiKey: undefined, model: 'm', maxCallsPerHour: 10, cooldownMs: 0, log });
  assert.equal(await none.say({ topic: 'status', facts: 'x' }), null);
  const capped = new GatewayVoice({ gatewayUrl: 'http://127.0.0.1:1', apiKey: 'k', model: 'm', maxCallsPerHour: 0, cooldownMs: 0, log });
  assert.equal(await capped.say({ topic: 'status', facts: 'x' }), null);
  assert.equal(capped.fallbackCount, 1);
});

test('a death that was never replayed is still found: from the database at startup, or from a DEAD care result', async () => {
  // 1. The database already knows the pet died (recorded by an earlier run).
  const stats = new Stats(':memory:');
  stats.setStatus(status({ stage: 'ADULT', sick: true }));
  stats.recordNeed(need({ eventId: 'dead', need: 'dead', severity: 3, stage: 'DEAD' }));
  const transport = new FakeTransport();
  const c = cfg();
  const bridge = new CareBridge({ cfg: c, topics, stats, brain: new Brain(c.careCooldownMs), transport, log: createLogger('error'), now: () => T0 + 60_000 });
  await bridge.start();
  await new Promise((r) => setTimeout(r, 20));
  try {
    assert.equal(stats.getMourning()?.petId, 'p1');
    await bridge.rounds();
    assert.equal(transport.sent.length, 0, 'no care for the dead');
  } finally {
    await bridge.stop();
    stats.close();
  }

  // 2. No death notice at all, but Egbert answers a care action with stage DEAD.
  const h = await harness();
  try {
    await h.deliver(topics.status, status({ stage: 'ADULT', sick: true }));
    await h.deliver(topics.results, resultFor({ actionId: 'zz', applied: false, outcome: 'IGNORED', pet: { stage: 'DEAD', hunger: 3, happiness: 0, poop: 0, sick: true, asleep: true, lightOn: false } }));
    assert.equal(h.stats.getMourning()?.petId, 'p1');
    await h.bridge.rounds();
    assert.equal(h.transport.sent.length, 0);
  } finally {
    await h.cleanup();
  }
});

// --- the fleet ----------------------------------------------------------------

const pet = (slot: number, name: string, over: Partial<StatusSnapshot> = {}): StatusSnapshot =>
  status({ petId: `p-${name}`, name, slot, ...over });

test('care goes to each pet\'s own partition, keyed by its pet id, and the topics are made for the fleet', async () => {
  const h = await harness();
  try {
    assert.equal(h.transport.partitionsEnsured, 16);
    await h.deliver(topics.needs, need({ petId: 'p-a', petName: 'Mochibert', eventId: 'a1', slot: 1 }));
    await h.deliver(topics.needs, need({ petId: 'p-b', petName: 'Pixelbert', eventId: 'b1', slot: 2, need: 'dirty', poop: 3, severity: 2 }));
    await h.deliver(topics.needs, need({ petId: 'p-old', petName: 'Egbert', eventId: 'o1' })); // no slot: the first Egbert, slot 0
    const sent = h.transport.sent.map((s) => ({ key: s.key, partition: s.partition }));
    assert.deepEqual(sent, [
      { key: 'p-a', partition: 1 },
      { key: 'p-b', partition: 2 },
      { key: 'p-old', partition: 0 },
    ]);
  } finally {
    await h.cleanup();
  }
});

test('when one pet dies the others are still cared for, and only the dead pet is mourned', async () => {
  const h = await harness();
  try {
    await h.deliver(topics.status, pet(1, 'Mochibert', { hunger: 1 }), 'p-Mochibert');
    await h.deliver(topics.status, pet(2, 'Pixelbert', { hunger: 1 }), 'p-Pixelbert');
    await h.deliver(topics.status, null, 'p-Mochibert'); // the tombstone carries the pet's key
    assert.deepEqual(h.stats.allMourning().map((m) => m.name), ['Mochibert']);
    assert.equal(h.stats.getMourning('p-Pixelbert'), null);

    await h.bridge.rounds();
    assert.deepEqual(h.transport.sent.map((s) => s.key), ['p-Pixelbert'], 'the living one is fed, the dead one is not');
    assert.equal(h.transport.sent[0]!.partition, 2);
  } finally {
    await h.cleanup();
  }
});

test('a new generation in the same slot ends that pet\'s mourning, a pet in another slot does not', async () => {
  const h = await harness();
  try {
    await h.deliver(topics.status, pet(1, 'Mochibert'), 'p-Mochibert');
    await h.deliver(topics.status, pet(2, 'Pixelbert'), 'p-Pixelbert');
    await h.deliver(topics.status, null, 'p-Mochibert');
    await h.deliver(topics.status, null, 'p-Pixelbert');
    assert.equal(h.stats.allMourning().length, 2);

    await h.deliver(topics.status, pet(3, 'Blipbert', { petId: 'p-new3', generation: 2 })); // another slot, later generation
    assert.equal(h.stats.allMourning().length, 2, 'a stranger in slot 3 is nobody\'s replacement');

    await h.deliver(topics.status, pet(1, 'Mochibert', { petId: 'p-Mochibert-2', generation: 2, stage: 'EGG' }));
    assert.deepEqual(h.stats.allMourning().map((m) => m.name), ['Pixelbert'], 'slot 1 hatched again');
  } finally {
    await h.cleanup();
  }
});

test('a round is triage: emergencies first, then the worst need, and no more than the cap', async () => {
  const h = await harness({ maxCarePerRound: 2 });
  try {
    await h.deliver(topics.status, pet(1, 'Mochibert', { hunger: 2 })); // mild hunger
    await h.deliver(topics.status, pet(2, 'Pixelbert', { hunger: 0 })); // starving: an emergency
    await h.deliver(topics.status, pet(3, 'Blipbert', { poop: 3 })); // urgent mess
    await h.bridge.rounds();
    assert.deepEqual(h.transport.sent.map((s) => s.key), ['p-Pixelbert', 'p-Blipbert'], 'the mild hunger waits for the next round');

    h.advance(60_000);
    await h.bridge.rounds();
    assert.ok(h.transport.sent.some((s) => s.key === 'p-Mochibert'), 'it is fed in the next round');
  } finally {
    await h.cleanup();
  }
});

test('the fleet board lists every pet, and a name picks out one', async () => {
  const h = await harness();
  try {
    await h.deliver(topics.status, pet(0, 'Egbert'));
    await h.deliver(topics.status, pet(1, 'Mochibert', { hunger: 1 }));
    await h.deliver(topics.status, pet(2, 'Pixelbert'));
    await h.deliver(topics.status, null, 'p-Pixelbert');
    const chat = new CareChat(h.stats, { name: 'Carebert', kafkaConnected: () => true, careEnabled: true, now: () => T0 });

    const board = await chat.handle('fleet');
    assert.match(board, /3 pets, 1 needing care, 1 mourned/);
    assert.match(board, /\*\*Mochibert\*\* · slot 1 .*needs hungry/);
    assert.match(board, /🕯 \*\*Pixelbert\*\*/);
    assert.equal(await chat.handle('status'), board, 'several pets: status is the board');

    const one = await chat.handle('how is Mochibert');
    assert.match(one, /\*\*Mochibert\*\* · generation 1 · slot 1/);
    assert.doesNotMatch(one, /Egbert/);
    assert.match(await chat.handle('lessons for Pixelbert'), /mourning Pixelbert/);
    assert.match(await chat.handle('what does Mochibert need'), /Mochibert needs:/);
  } finally {
    await h.cleanup();
  }
});

test('a database from before the fleet is carried over: one status, one mourning, as slot 0', () => {
  const stats = new Stats(':memory:');
  try {
    stats.setMeta('last_status', JSON.stringify(status()));
    stats.setMeta('mourning', JSON.stringify({ petId: 'p1', name: 'Egbert', generation: 1, diedAt: T0, lessons: ['x'] }));
    (stats as unknown as { migrateSinglePet(): void }).migrateSinglePet();
    assert.equal(stats.getStatus()?.petId, 'p1');
    assert.equal(stats.getMourning('p1')?.slot, 0);
    assert.equal(stats.getMeta('last_status'), undefined);
    assert.equal(stats.getMeta('mourning'), undefined);
  } finally {
    stats.close();
  }
});

test('after the mourning period Carebert asks for a new egg on the dead pet\'s partition, once, and the new egg ends the mourning', async () => {
  const h = await harness({ mourningMs: 2 * 3_600_000 });
  try {
    await h.deliver(topics.status, pet(4, 'Blipbert'), 'p-Blipbert');
    await h.deliver(topics.status, pet(5, 'Tamabert'), 'p-Tamabert');
    await h.deliver(topics.status, null, 'p-Blipbert');

    h.advance(119 * 60_000);
    await h.bridge.rounds();
    assert.equal(h.transport.sent.filter((s) => JSON.parse(s.value).action === 'hatch').length, 0, 'still mourning at 119 minutes');

    h.advance(2 * 60_000);
    await h.bridge.rounds();
    const hatches = h.transport.sent.filter((s) => JSON.parse(s.value).action === 'hatch');
    assert.equal(hatches.length, 1, 'only the dead pet is asked about');
    assert.equal(hatches[0]!.key, 'p-Blipbert');
    assert.equal(hatches[0]!.partition, 4);
    assert.equal(JSON.parse(hatches[0]!.value).petId, 'p-Blipbert');

    h.advance(2 * 60_000);
    await h.bridge.rounds();
    assert.equal(h.transport.sent.filter((s) => JSON.parse(s.value).action === 'hatch').length, 1, 'not asked again straight away');

    await h.deliver(topics.status, pet(4, 'Blipbert', { petId: 'p-Blipbert-2', generation: 2, stage: 'EGG' }));
    assert.equal(h.stats.allMourning().length, 0, 'the new egg ends the mourning');
    h.advance(20 * 60_000);
    await h.bridge.rounds();
    assert.equal(h.transport.sent.filter((s) => JSON.parse(s.value).action === 'hatch').length, 1, 'nothing more to ask');
  } finally {
    await h.cleanup();
  }
});

test('MOURNING_HOURS sets the period; 0 asks at the next round', async () => {
  const h = await harness({ mourningMs: 0 });
  try {
    await h.deliver(topics.status, pet(1, 'Mochibert'), 'p-Mochibert');
    await h.deliver(topics.status, null, 'p-Mochibert');
    await h.bridge.rounds();
    assert.equal(h.transport.sent.filter((s) => JSON.parse(s.value).action === 'hatch').length, 1);
  } finally {
    await h.cleanup();
  }
});
