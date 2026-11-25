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
  sent: { topic: string; key: string; value: string; headers?: Record<string, string> }[] = [];
  handler: ((topic: string, value: string | null) => Promise<void>) | null = null;
  subscriptions: { topic: string; fromBeginning: boolean }[] = [];
  async connect() {}
  async ensureTopics() {}
  async send(topic: string, key: string, value: string, headers?: Record<string, string>) {
    this.sent.push({ topic, key, value, headers });
  }
  async subscribe(t: { topic: string; fromBeginning: boolean }[], fn: (topic: string, value: string | null) => Promise<void>) {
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
    kafka: { enabled: true, brokers: ['x:1'], ssl: false, sslVerify: false, username: undefined, password: undefined, clientId: 't', groupId: 'g', topicPrefix: '', replicationFactor: 1 },
    careCooldownMs: 30_000,
    roundsIntervalMs: 3_600_000,
    careEnabled: true,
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
    deliver: (topic: string, value: unknown | null) => transport.handler!(topic, value === null ? null : typeof value === 'string' ? value : JSON.stringify(value)),
    cleanup: async () => {
      await bridge.stop();
      stats.close();
    },
  };
}

// --- brain ------------------------------------------------------------------

test('every need but death has an answer', () => {
  assert.equal(ACTION_FOR_NEED.hungry, 'feed');
  assert.equal(ACTION_FOR_NEED.bored, 'snack');
  assert.equal(ACTION_FOR_NEED.dirty, 'clean');
  assert.equal(ACTION_FOR_NEED.sick, 'medicine');
  assert.equal(ACTION_FOR_NEED.sleepy, 'lights_off');
  assert.equal(ACTION_FOR_NEED.dead, null);
});

test('the brain waits out its cooldown per pet and need, and forgets a pet on request', () => {
  const b = new Brain(30_000);
  assert.equal(b.decide('p1', 'hungry', 2, T0, 'event')?.action, 'feed');
  assert.equal(b.decide('p1', 'hungry', 2, T0 + 10_000, 'event'), null, 'too soon');
  assert.equal(b.decide('p1', 'bored', 1, T0 + 10_000, 'event')?.action, 'snack', 'another need is independent');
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
    assert.match(chat.handle('stats'), /Nothing to report yet/);

    await h.deliver(topics.status, status({ hunger: 1 }));
    await h.deliver(topics.needs, need({ plea: 'I have not eaten since the Cretaceous.' }));
    await h.deliver(topics.results, {
      actionId: 'act-1', petId: 'p1', action: 'feed', applied: true, outcome: 'OK', message: 'Finally. Nom. Do not tell the others.',
      pet: { stage: 'CHILD', hunger: 4, happiness: 3, poop: 0, sick: false, asleep: false, lightOn: true },
      at: new Date(T0).toISOString(),
    });

    const stats = chat.handle('give me the stats');
    assert.match(stats, /Needs I have seen: 1/);
    assert.match(stats, /Care actions sent: 1 \(feed 1\)/);
    assert.match(stats, /Actions that clearly helped \(outcome OK\): 1/);

    assert.match(chat.handle('how is egbert?'), /Egbert\*\* · generation 1/);
    assert.match(chat.handle('how is egbert?'), /Cretaceous/, 'quotes his latest plea');
    assert.match(chat.handle('needs'), /hungry \(severity 2\) — I answer with feed/);
    assert.match(chat.handle('what did you do lately'), /feed for hungry → OK/);
    assert.match(chat.handle('what did you do lately'), /Egbert: “Finally\. Nom/, 'quotes his reply');
    assert.match(chat.handle('what do you take care of?'), /hungry → feed/);
    assert.match(chat.handle('blah'), /I'm Carebert/);
  } finally {
    await h.cleanup();
  }
});
