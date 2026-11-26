// brain.ts — Carebert's decisions. Deterministic rules, no model: which care
// action answers which need, and how often it may try again.

import type { CareAction, NeedKind } from './kafka/contract.ts';

// What each need calls for. Dead pets cannot be cared for.
export const ACTION_FOR_NEED: Record<NeedKind, CareAction | null> = {
  hungry: 'feed',
  bored: 'play', // a round of play lifts happiness and burns weight; a sick pet gets a snack instead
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
  //
  // A sleeping pet refuses all care except the lights, so while he sleeps the
  // only useful things are: lights off when he is merely sleepy, and, in an
  // emergency, lights ON to wake him so that the treatment can follow.
  decide(
    petId: string,
    need: NeedKind,
    severity: number,
    now: number,
    source: 'event' | 'round',
    state: { asleep: boolean; emergency: boolean; sick?: boolean } = { asleep: false, emergency: false },
  ): Decision | null {
    let action = ACTION_FOR_NEED[need];
    let slot: string = need;
    if (state.asleep && action !== null) {
      if (state.emergency) {
        if (need === 'sleepy') return null; // never dim the light on a pet in trouble
        if (severity < 3 || (need !== 'sick' && need !== 'hungry' && need !== 'dirty')) return null; // he cannot take it now
        action = 'lights_on';
        slot = 'wake';
      } else if (need !== 'sleepy') {
        return null; // let him sleep; it would only be refused
      }
    }
    if (action === 'play' && state.sick) action = 'snack'; // a sick pet cannot play
    if (action === null) return null;
    const key = `${petId}:${slot}`;
    const last = this.lastTried.get(key);
    if (last !== undefined && now - last < this.cooldownMs) return null;
    this.lastTried.set(key, now);
    const urgency = severity >= 3 ? 'critical' : severity === 2 ? 'urgent' : 'mild';
    const why = action === 'lights_on' ? `emergency wake-up: ${need} (${urgency}, from ${source})` : `${need} (${urgency}, from ${source})`;
    return { action, reason: why };
  }

  forgetPet(petId: string): void {
    for (const k of [...this.lastTried.keys()]) if (k.startsWith(`${petId}:`)) this.lastTried.delete(k);
  }
}
