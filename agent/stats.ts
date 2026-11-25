// stats.ts — Carebert's memory, in SQLite on the platform's /data volume, so the
// numbers survive restarts and redeploys. Everything the chat reports is
// computed here by SQL, never remembered by a model.

import { DatabaseSync } from 'node:sqlite';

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
    `);
    // A database created before Egbert's words were stored gets the columns now.
    for (const stmt of ['ALTER TABLE need_seen ADD COLUMN plea TEXT', 'ALTER TABLE care_action ADD COLUMN message TEXT']) {
      try {
        this.db.exec(stmt);
      } catch {
        /* the column already exists */
      }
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

  setStatus(s: StatusSnapshot): void {
    this.setMeta('last_status', JSON.stringify(s));
  }

  getStatus(): StatusSnapshot | null {
    const raw = this.getMeta('last_status');
    return raw ? (JSON.parse(raw) as StatusSnapshot) : null;
  }

  setMeta(key: string, value: string): void {
    this.db.prepare('INSERT INTO meta (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value').run(key, value);
  }

  getMeta(key: string): string | undefined {
    const row = this.db.prepare('SELECT value FROM meta WHERE key = ?').get(key) as { value: string } | undefined;
    return row?.value;
  }

  // The latest thing Egbert said about a need, if he said anything.
  latestPlea(): { need: string; plea: string; at: number } | null {
    const row = this.db
      .prepare('SELECT need, plea, at FROM need_seen WHERE plea IS NOT NULL AND plea != \'\' ORDER BY at DESC LIMIT 1')
      .get() as { need: string; plea: string; at: number } | undefined;
    return row ?? null;
  }

  recentActions(limit = 8): ActionRow[] {
    return this.db.prepare('SELECT * FROM care_action ORDER BY sent_at DESC LIMIT ?').all(limit) as unknown as ActionRow[];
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
