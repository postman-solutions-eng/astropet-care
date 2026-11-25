// brain.ts — Carebert's decisions. Deterministic rules, no model: which care
// action answers which need, and how often it may try again.

import type { CareAction, NeedKind } from './kafka/contract.ts';

// What each need calls for. Dead pets cannot be cared for.
export const ACTION_FOR_NEED: Record<NeedKind, CareAction | null> = {
  hungry: 'feed',
  bored: 'snack', // a treat lifts happiness; the guessing game is chat-only
  dirty: 'clean',
  sick: 'medicine',
  sleepy: 'lights_off',
  dead: null,
};

export interface Decision {
  action: CareAction;
  reason: string;
}

export class Brain {
  private readonly lastTried = new Map<string, number>();

  private readonly cooldownMs: number;

  constructor(cooldownMs: number) {
    this.cooldownMs = cooldownMs;
  }

  // Decide what to do about a need, or null when there is nothing to do or it
  // was tried too recently (the pet needs a moment to react, and a reminder
  // event must not cause a second feed straight after the first).
  decide(petId: string, need: NeedKind, severity: number, now: number, source: 'event' | 'round'): Decision | null {
    const action = ACTION_FOR_NEED[need];
    if (action === null) return null;
    const key = `${petId}:${need}`;
    const last = this.lastTried.get(key);
    if (last !== undefined && now - last < this.cooldownMs) return null;
    this.lastTried.set(key, now);
    const urgency = severity >= 3 ? 'critical' : severity === 2 ? 'urgent' : 'mild';
    return { action, reason: `${need} (${urgency}, from ${source})` };
  }

  forgetPet(petId: string): void {
    for (const k of [...this.lastTried.keys()]) if (k.startsWith(`${petId}:`)) this.lastTried.delete(k);
  }
}
