// stats.ts — Carebert's memory, in SQLite on the platform's /data volume, so the
// numbers survive restarts and redeploys. Everything the chat reports is
// computed here by SQL, never remembered by a model.

import { DatabaseSync } from 'node:sqlite';

import type { Mourning, PetFacts } from './mourning.ts';
import { slotOf } from './kafka/contract.ts';
import type { CareAction, CareResult, NeedEvent, NeedKind, StatusSnapshot } from './kafka/contract.ts';

export interface ActionRow {
  action_id: string;
  need: string;
  need_event_id: string | null;
  action: string;
  pet_id: string;
  reason: string | null;
  sent_at: number;
  need_at: number | null;
  outcome: string | null;
  applied: number | null;
  result_at: number | null;
  message: string | null;
}

export interface Summary {
  needsSeen: number;
  actionsSent: number;
  resultsReceived: number;
  helped: number; // applied and outcome OK
  byAction: Record<string, number>;
  byOutcome: Record<string, number>;
  byNeed: Record<string, number>;
  avgReactionMs: number | null; // need announced -> care sent
  avgRoundTripMs: number | null; // care sent -> result received
  since: number | null;
}

export class Stats {
  readonly db: DatabaseSync;

  constructor(path: string) {
    this.db = new DatabaseSync(path);
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS need_seen (
        event_id TEXT PRIMARY KEY, pet_id TEXT NOT NULL, need TEXT NOT NULL,
        severity INTEGER NOT NULL, reminder INTEGER NOT NULL, at INTEGER NOT NULL, plea TEXT
      );
      CREATE TABLE IF NOT EXISTS care_action (
        action_id TEXT PRIMARY KEY, need TEXT NOT NULL, need_event_id TEXT, action TEXT NOT NULL,
        pet_id TEXT NOT NULL, reason TEXT, sent_at INTEGER NOT NULL, need_at INTEGER,
        outcome TEXT, applied INTEGER, result_at INTEGER, message TEXT
      );
      CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
      -- The fleet: the latest status of every pet, and who is being mourned.
      CREATE TABLE IF NOT EXISTS pet_status (
        pet_id TEXT PRIMARY KEY, slot INTEGER NOT NULL, name TEXT NOT NULL, generation INTEGER NOT NULL,
        json TEXT NOT NULL, seq INTEGER NOT NULL
      );
      CREATE TABLE IF NOT EXISTS mourning (
        pet_id TEXT PRIMARY KEY, slot INTEGER NOT NULL, generation INTEGER NOT NULL, died_at INTEGER NOT NULL, json TEXT NOT NULL
      );
    `);
    this.migrateSinglePet();
    // A database created before Egbert's words were stored gets the columns now.
    for (const stmt of ['ALTER TABLE need_seen ADD COLUMN plea TEXT', 'ALTER TABLE care_action ADD COLUMN message TEXT']) {
      try {
        this.db.exec(stmt);
      } catch {
        /* the column already exists */
      }
    }
  }

  // A database from before the fleet kept one status and one mourning in meta; move them over.
  private migrateSinglePet(): void {
    const status = this.getMeta('last_status');
    if (status) {
      this.setStatus(JSON.parse(status) as StatusSnapshot);
      this.db.prepare("DELETE FROM meta WHERE key = 'last_status'").run();
    }
    const mourning = this.getMeta('mourning');
    if (mourning) {
      const old = JSON.parse(mourning) as Mourning;
      this.setMourning({ ...old, slot: old.slot ?? 0 });
      this.db.prepare("DELETE FROM meta WHERE key = 'mourning'").run();
    }
  }

  close(): void {
    this.db.close();
  }

  recordNeed(e: NeedEvent): boolean {
    const r = this.db
      .prepare('INSERT OR IGNORE INTO need_seen (event_id, pet_id, need, severity, reminder, at, plea) VALUES (?,?,?,?,?,?,?)')
      .run(e.eventId, e.petId, e.need, e.severity, e.reminder ? 1 : 0, Date.parse(e.at), e.plea ?? null);
    return Number(r.changes) > 0; // false when the same event arrives twice
  }

  recordAction(a: {
    actionId: string;
    need: NeedKind;
    needEventId?: string;
    action: CareAction;
    petId: string;
    reason?: string;
    sentAt: number;
    needAt?: number;
  }): void {
    this.db
      .prepare(
        `INSERT OR IGNORE INTO care_action (action_id, need, need_event_id, action, pet_id, reason, sent_at, need_at)
         VALUES (?,?,?,?,?,?,?,?)`,
      )
      .run(a.actionId, a.need, a.needEventId ?? null, a.action, a.petId, a.reason ?? null, a.sentAt, a.needAt ?? null);
  }

  recordResult(r: CareResult, receivedAt: number): boolean {
    const res = this.db
      .prepare('UPDATE care_action SET outcome = ?, applied = ?, result_at = ?, message = ? WHERE action_id = ? AND result_at IS NULL')
      .run(r.outcome, r.applied ? 1 : 0, receivedAt, r.message ?? null, r.actionId);
    return Number(res.changes) > 0;
  }

  // --- the fleet ---------------------------------------------------------------

  setStatus(s: StatusSnapshot): void {
    this.db
      .prepare(
        `INSERT INTO pet_status (pet_id, slot, name, generation, json, seq)
         VALUES (?, ?, ?, ?, ?, (SELECT COALESCE(MAX(seq), 0) + 1 FROM pet_status))
         ON CONFLICT(pet_id) DO UPDATE SET slot = excluded.slot, name = excluded.name, generation = excluded.generation,
           json = excluded.json, seq = excluded.seq`,
      )
      .run(s.petId, slotOf(s), s.name, s.generation, JSON.stringify(s));
  }

  // One pet's latest status; without an id, the pet heard from most recently.
  getStatus(petId?: string): StatusSnapshot | null {
    const row = (
      petId === undefined
        ? this.db.prepare('SELECT json FROM pet_status ORDER BY seq DESC LIMIT 1').get()
        : this.db.prepare('SELECT json FROM pet_status WHERE pet_id = ?').get(petId)
    ) as { json: string } | undefined;
    return row ? (JSON.parse(row.json) as StatusSnapshot) : null;
  }

  // Every pet I know, in slot order.
  allStatuses(): StatusSnapshot[] {
    return (this.db.prepare('SELECT json FROM pet_status ORDER BY slot, generation DESC, name').all() as { json: string }[]).map(
      (r) => JSON.parse(r.json) as StatusSnapshot,
    );
  }

  // The pet that lives in this slot now (the highest generation).
  statusInSlot(slot: number): StatusSnapshot | null {
    const row = this.db.prepare('SELECT json FROM pet_status WHERE slot = ? ORDER BY generation DESC, seq DESC LIMIT 1').get(slot) as
      | { json: string }
      | undefined;
    return row ? (JSON.parse(row.json) as StatusSnapshot) : null;
  }

  setMeta(key: string, value: string): void {
    this.db.prepare('INSERT INTO meta (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value').run(key, value);
  }

  getMeta(key: string): string | undefined {
    const row = this.db.prepare('SELECT value FROM meta WHERE key = ?').get(key) as { value: string } | undefined;
    return row?.value;
  }

  // --- mourning ---------------------------------------------------------------

  // Mourning is per pet. setMourning(null) clears everyone; clearMourning(petId) one pet.
  setMourning(m: Mourning | null): void {
    if (m === null) {
      this.db.prepare('DELETE FROM mourning').run();
      return;
    }
    this.db
      .prepare(
        `INSERT INTO mourning (pet_id, slot, generation, died_at, json) VALUES (?,?,?,?,?)
         ON CONFLICT(pet_id) DO UPDATE SET slot = excluded.slot, generation = excluded.generation, died_at = excluded.died_at, json = excluded.json`,
      )
      .run(m.petId, m.slot, m.generation, m.diedAt, JSON.stringify(m));
  }

  clearMourning(petId: string): void {
    this.db.prepare('DELETE FROM mourning WHERE pet_id = ?').run(petId);
  }

  // One pet's mourning; without an id, the most recent death.
  getMourning(petId?: string): Mourning | null {
    const row = (
      petId === undefined
        ? this.db.prepare('SELECT json FROM mourning ORDER BY died_at DESC LIMIT 1').get()
        : this.db.prepare('SELECT json FROM mourning WHERE pet_id = ?').get(petId)
    ) as { json: string } | undefined;
    return row ? (JSON.parse(row.json) as Mourning) : null;
  }

  allMourning(): Mourning[] {
    return (this.db.prepare('SELECT json FROM mourning ORDER BY died_at DESC').all() as { json: string }[]).map((r) => JSON.parse(r.json) as Mourning);
  }

  // When the pet's death was announced, if we saw it.
  deadNeedAt(petId: string): number | null {
    const row = this.db.prepare("SELECT MIN(at) AS at FROM need_seen WHERE pet_id = ? AND need = 'dead'").get(petId) as { at: number | null };
    return row.at ?? null;
  }

  // What my own records say about the care I gave this pet.
  petFacts(petId: string, diedAt: number): PetFacts {
    const n = (sql: string, ...p: (string | number)[]): number =>
      Number((this.db.prepare(sql).get(...p) as { c: number | null }).c ?? 0);
    // The illness that preceded the death began with the first sick notice after the
    // last time medicine worked (earlier illnesses were cured).
    const cured = n("SELECT MAX(sent_at) AS c FROM care_action WHERE pet_id = ? AND action = 'medicine' AND applied = 1 AND outcome = 'OK'", petId);
    const sick = this.db.prepare("SELECT MIN(at) AS at FROM need_seen WHERE pet_id = ? AND need = 'sick' AND at > ?").get(petId, cured) as { at: number | null };
    const sinceSick = sick.at ?? diedAt + 1;
    return {
      actionsSent: n('SELECT COUNT(*) AS c FROM care_action WHERE pet_id = ? AND sent_at <= ?', petId, diedAt),
      helped: n("SELECT COUNT(*) AS c FROM care_action WHERE pet_id = ? AND applied = 1 AND outcome = 'OK'", petId),
      refusedAsleep: n("SELECT COUNT(*) AS c FROM care_action WHERE pet_id = ? AND outcome = 'IGNORED' AND sent_at <= ?", petId, diedAt),
      wakeUpsSent: n("SELECT COUNT(*) AS c FROM care_action WHERE pet_id = ? AND action = 'lights_on' AND reason LIKE 'emergency wake-up%'", petId),
      wakeUpsWorked: n("SELECT COUNT(*) AS c FROM care_action WHERE pet_id = ? AND action = 'lights_on' AND reason LIKE 'emergency wake-up%' AND applied = 1", petId),
      // Medicine counts only from the onset of the illness that came before the death.
      medicineSent: n("SELECT COUNT(*) AS c FROM care_action WHERE pet_id = ? AND action = 'medicine' AND sent_at >= ? AND sent_at <= ?", petId, sinceSick, diedAt),
      medicineApplied: n("SELECT COUNT(*) AS c FROM care_action WHERE pet_id = ? AND action = 'medicine' AND applied = 1 AND outcome = 'OK' AND sent_at >= ?", petId, sinceSick),
      sentAfterDeath: n('SELECT COUNT(*) AS c FROM care_action WHERE pet_id = ? AND sent_at > ?', petId, diedAt),
      firstSickAt: sick.at ?? null,
      diedAt,
    };
  }

  // The latest thing Egbert said about a need, if he said anything.
  latestPlea(petId?: string): { need: string; plea: string; at: number } | null {
    const row = (
      petId === undefined
        ? this.db.prepare("SELECT need, plea, at FROM need_seen WHERE plea IS NOT NULL AND plea != '' ORDER BY at DESC LIMIT 1").get()
        : this.db.prepare("SELECT need, plea, at FROM need_seen WHERE pet_id = ? AND plea IS NOT NULL AND plea != '' ORDER BY at DESC LIMIT 1").get(petId)
    ) as { need: string; plea: string; at: number } | undefined;
    return row ?? null;
  }

  recentActions(limit = 8, petId?: string): ActionRow[] {
    return (
      petId === undefined
        ? this.db.prepare('SELECT * FROM care_action ORDER BY sent_at DESC LIMIT ?').all(limit)
        : this.db.prepare('SELECT * FROM care_action WHERE pet_id = ? ORDER BY sent_at DESC LIMIT ?').all(petId, limit)
    ) as unknown as ActionRow[];
  }

  // Care actions sent and how many clearly helped, per pet.
  carePerPet(): { petId: string; sent: number; helped: number }[] {
    return this.db
      .prepare(
        `SELECT pet_id AS petId, COUNT(*) AS sent,
                SUM(CASE WHEN applied = 1 AND outcome = 'OK' THEN 1 ELSE 0 END) AS helped
         FROM care_action GROUP BY pet_id ORDER BY sent DESC`,
      )
      .all()
      .map((r) => ({ petId: String((r as { petId: string }).petId), sent: Number((r as { sent: number }).sent), helped: Number((r as { helped: number | null }).helped ?? 0) }));
  }

  summary(): Summary {
    const one = (sql: string) => (this.db.prepare(sql).get() as Record<string, number | null>) ?? {};
    const group = (sql: string) =>
      Object.fromEntries((this.db.prepare(sql).all() as { k: string; n: number }[]).map((r) => [r.k, r.n]));
    const counts = one(
      `SELECT (SELECT COUNT(*) FROM need_seen) AS needs,
              (SELECT COUNT(*) FROM care_action) AS sent,
              (SELECT COUNT(*) FROM care_action WHERE result_at IS NOT NULL) AS results,
              (SELECT COUNT(*) FROM care_action WHERE applied = 1 AND outcome = 'OK') AS helped,
              (SELECT AVG(sent_at - need_at) FROM care_action WHERE need_at IS NOT NULL) AS reaction,
              (SELECT AVG(result_at - sent_at) FROM care_action WHERE result_at IS NOT NULL) AS roundtrip,
              (SELECT MIN(sent_at) FROM care_action) AS since`,
    );
    return {
      needsSeen: Number(counts.needs ?? 0),
      actionsSent: Number(counts.sent ?? 0),
      resultsReceived: Number(counts.results ?? 0),
      helped: Number(counts.helped ?? 0),
      byAction: group('SELECT action AS k, COUNT(*) AS n FROM care_action GROUP BY action ORDER BY n DESC'),
      byOutcome: group("SELECT COALESCE(outcome, 'pending') AS k, COUNT(*) AS n FROM care_action GROUP BY 1 ORDER BY n DESC"),
      byNeed: group('SELECT need AS k, COUNT(*) AS n FROM care_action GROUP BY need ORDER BY n DESC'),
      avgReactionMs: counts.reaction === null || counts.reaction === undefined ? null : Math.round(Number(counts.reaction)),
      avgRoundTripMs: counts.roundtrip === null || counts.roundtrip === undefined ? null : Math.round(Number(counts.roundtrip)),
      since: counts.since === null || counts.since === undefined ? null : Number(counts.since),
    };
  }
}
