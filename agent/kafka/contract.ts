// kafka/contract.ts — what Carebert reads from Egbert and what it sends back.
// This mirrors astropet/agent/kafka/contract.ts; the AsyncAPI specs in
// postman/specs are the shared definition. Parsing is defensive: a malformed
// record is skipped and counted, never thrown.

export interface TopicNames {
  needs: string;
  care: string;
  results: string;
  status: string;
}

export const DEFAULT_TOPICS: TopicNames = {
  needs: 'egbert.needs',
  care: 'carebert.care',
  results: 'egbert.care-results',
  status: 'egbert.status',
};

export type NeedKind = 'hungry' | 'bored' | 'dirty' | 'sick' | 'sleepy' | 'dead';
export const NEED_KINDS: readonly NeedKind[] = ['hungry', 'bored', 'dirty', 'sick', 'sleepy', 'dead'];

export interface NeedEvent {
  eventId: string;
  petId: string;
  petName: string;
  generation: number;
  need: NeedKind;
  severity: 1 | 2 | 3;
  hearts: { hunger: number; happiness: number };
  poop: number;
  sick: boolean;
  asleep: boolean;
  lightOn: boolean;
  stage: string;
  tick: number;
  reminder: boolean;
  plea?: string; // Egbert's own words for the need
  slot?: number; // the pet's slot = its partition on every topic (absent from the first Egbert: slot 0)
  at: string;
}

export interface StatusSnapshot {
  petId: string;
  name: string;
  generation: number;
  stage: string;
  breed: string | null;
  hunger: number;
  happiness: number;
  discipline: number;
  weight: number;
  poop: number;
  sick: boolean;
  asleep: boolean;
  lightOn: boolean;
  ageTicks: number;
  slot?: number;
  at: string;
}

export type CareAction =
  | 'feed'
  | 'snack'
  | 'play'
  | 'clean'
  | 'medicine'
  | 'praise'
  | 'scold'
  | 'lights_on'
  | 'lights_off'
  | 'hatch'; // for a pet that has died: a new egg in its slot

export interface CareRequest {
  actionId: string;
  action: CareAction;
  petId?: string;
  needEventId?: string;
  reason?: string;
  by: string;
  at: string;
}

export interface CareResult {
  actionId: string;
  needEventId?: string;
  petId: string;
  action: string;
  applied: boolean;
  outcome: string;
  reason?: string;
  message?: string; // Egbert's in-character reply
  pet: { stage: string; hunger: number; happiness: number; poop: number; sick: boolean; asleep: boolean; lightOn: boolean };
  at: string;
}

function isObj(v: unknown): v is Record<string, unknown> {
  return typeof v === 'object' && v !== null && !Array.isArray(v);
}

// Where a pet lives: its slot, which is also its partition. Pets from before the fleet are slot 0.
export function slotOf(x: { slot?: number } | null | undefined): number {
  return typeof x?.slot === 'number' && Number.isInteger(x.slot) && x.slot >= 0 ? x.slot : 0;
}

export function parseJson(value: string | null): unknown {
  if (value === null) return null;
  try {
    return JSON.parse(value);
  } catch {
    return undefined;
  }
}

export function parseNeedEvent(v: unknown): NeedEvent | null {
  if (!isObj(v)) return null;
  if (typeof v.eventId !== 'string' || typeof v.petId !== 'string') return null;
  if (typeof v.need !== 'string' || !(NEED_KINDS as readonly string[]).includes(v.need)) return null;
  if (v.severity !== 1 && v.severity !== 2 && v.severity !== 3) return null;
  if (typeof v.at !== 'string' || Number.isNaN(Date.parse(v.at))) return null;
  return v as unknown as NeedEvent;
}

export function parseStatus(v: unknown): StatusSnapshot | null {
  if (!isObj(v)) return null;
  if (typeof v.petId !== 'string' || typeof v.stage !== 'string') return null;
  for (const k of ['hunger', 'happiness', 'poop'] as const) if (typeof v[k] !== 'number') return null;
  if (typeof v.at !== 'string') return null;
  return v as unknown as StatusSnapshot;
}

export function parseResult(v: unknown): CareResult | null {
  if (!isObj(v)) return null;
  if (typeof v.actionId !== 'string' || typeof v.petId !== 'string') return null;
  if (typeof v.outcome !== 'string' || typeof v.applied !== 'boolean') return null;
  return v as unknown as CareResult;
}

// Trouble that cannot wait for morning. These are Egbert's own severity-3 cases
// (sick, starving, very dirty); lights on wakes him only for these.
export function inEmergency(s: { stage: string; sick: boolean; hunger: number; poop: number }): boolean {
  return s.stage !== 'DEAD' && s.stage !== 'EGG' && (s.sick || s.hunger === 0 || s.poop >= 4);
}

// The needs a status snapshot implies (the same rules Egbert uses to publish
// them), used for rounds when no fresh need event arrived.
export function needsFromStatus(s: StatusSnapshot): { need: NeedKind; severity: 1 | 2 | 3 }[] {
  if (s.stage === 'DEAD') return [{ need: 'dead', severity: 3 }];
  if (s.stage === 'EGG') return [];
  const out: { need: NeedKind; severity: 1 | 2 | 3 }[] = [];
  if (s.hunger <= 2) out.push({ need: 'hungry', severity: (3 - s.hunger) as 1 | 2 | 3 });
  if (s.happiness <= 2) out.push({ need: 'bored', severity: (3 - s.happiness) as 1 | 2 | 3 });
  if (s.poop >= 2) out.push({ need: 'dirty', severity: s.poop >= 4 ? 3 : s.poop === 3 ? 2 : 1 });
  if (s.sick) out.push({ need: 'sick', severity: 3 });
  if (s.asleep && s.lightOn) out.push({ need: 'sleepy', severity: 1 });
  return out;
}
