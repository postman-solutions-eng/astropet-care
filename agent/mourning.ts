// mourning.ts — what Carebert does when the pet dies: stop caring, remember, and
// work out from its own numbers what it should do differently next time.
// Pure: facts in, sentences out. Nothing is invented; every lesson quotes a count.

export interface PetFacts {
  actionsSent: number;
  helped: number; // applied and outcome OK
  refusedAsleep: number; // care sent before the death that came back IGNORED (a sleeping pet refuses it)
  wakeUpsSent: number; // lights_on sent as an emergency wake-up
  wakeUpsWorked: number; // ... that were applied
  medicineSent: number;
  medicineApplied: number;
  sentAfterDeath: number; // care sent after the pet had died
  firstSickAt: number | null;
  diedAt: number;
}

export interface Mourning {
  petId: string;
  name: string;
  generation: number;
  slot: number;
  diedAt: number;
  lessons: string[];
}

function span(ms: number): string {
  const min = Math.round(ms / 60_000);
  return min < 90 ? `${min} min` : `${(min / 60).toFixed(1)} h`;
}

export function reflect(name: string, f: PetFacts): string[] {
  const lessons: string[] = [];

  if (f.actionsSent === 0) {
    lessons.push(`I never got to send ${name} any care at all, so there is nothing to learn about my care, only about my timing.`);
  } else {
    lessons.push(`I sent ${f.actionsSent} care action${f.actionsSent === 1 ? '' : 's'} and ${f.helped} of them clearly helped.`);
  }

  if (f.refusedAsleep > 0) {
    if (f.wakeUpsSent === 0) {
      lessons.push(
        `${f.refusedAsleep} of my care actions bounced off ${name} because he was asleep, and I never tried to wake him. ` +
          `Next time, in an emergency, I switch the light on first and treat him once he is awake.`,
      );
    } else {
      lessons.push(
        `I woke ${name} with the light ${f.wakeUpsWorked} time${f.wakeUpsWorked === 1 ? '' : 's'} (${f.wakeUpsSent} tried), ` +
          `yet ${f.refusedAsleep} care actions still bounced off a sleeping pet. ` +
          `Next time I should wait for the wake-up to be confirmed before I send anything else.`,
      );
    }
  }

  if (f.firstSickAt !== null && f.medicineApplied === 0) {
    lessons.push(
      `${name} was sick for ${span(f.diedAt - f.firstSickAt)} before he died, and none of my ${f.medicineSent} medicine ` +
        `attempts took effect. Medicine that is refused over and over is a signal to change the approach, not to repeat it.`,
    );
  }

  if (f.sentAfterDeath > 0) {
    lessons.push(
      `After he died I kept sending care to a pet that was gone, ${f.sentAfterDeath} more times. ` +
        `I now stop as soon as I see his death notice or the end of his status record.`,
    );
  }

  if (lessons.length === 1) {
    lessons.push('I cannot find a mistake in my own numbers. That is not the same as having done enough.');
  }
  return lessons;
}
