// chat.ts — what Carebert says in chat. Deterministic: every number comes from
// the stats database, nothing is invented. Keywords are matched loosely.

import type { Stats } from './stats.ts';
import type { StatusSnapshot } from './kafka/contract.ts';
import { needsFromStatus, slotOf } from './kafka/contract.ts';
import { ACTION_FOR_NEED } from './brain.ts';
import type { CareVoice, Topic } from './voice.ts';

export const HELP = [
  "I'm Carebert. I look after Egbert and his brothers and sisters, virtual pets, and I talk to them over Kafka.",
  '',
  'Ask me (add a pet\'s name to ask about just that pet):',
  '',
  '- `fleet` — everyone I look after, on one board',
  '- `stats` — how many needs I saw, what I did about them, how fast, and for whom',
  '- `status` — how the pets are doing, as far as I know',
  '- `needs` — what they need right now',
  '- `mourning` / `lessons` — when a pet has died: how I am, and what I would do differently',
  '- `last` — my most recent care actions and how they went',
  '- `duties` / `what do you do` — what I take care of and how',
  '- `help` — this list',
].join('\n');

const hearts = (n: number) => '♥'.repeat(Math.max(0, n)) + '♡'.repeat(Math.max(0, 4 - n));

function ago(ms: number): string {
  const s = Math.round(ms / 1000);
  if (s < 60) return `${s}s ago`;
  if (s < 3600) return `${Math.round(s / 60)} min ago`;
  return `${(s / 3600).toFixed(1)} h ago`;
}

function dur(ms: number | null): string {
  if (ms === null) return 'n/a';
  return ms < 1000 ? `${ms} ms` : `${(ms / 1000).toFixed(1)} s`;
}

export class CareChat {
  private readonly stats: Stats;
  private readonly info: { name: string; kafkaConnected: () => boolean; careEnabled: boolean; now?: () => number; voice?: CareVoice };

  constructor(
    stats: Stats,
    info: { name: string; kafkaConnected: () => boolean; careEnabled: boolean; now?: () => number; voice?: CareVoice },
  ) {
    this.stats = stats;
    this.info = info;
  }

  // The answer is always the deterministic text. When there is a voice, a short
  // in-character paragraph goes above it; the voice only words what the facts say.
  async handle(text: string, topicHint?: Topic): Promise<string> {
    const t = ` ${text.trim().toLowerCase()} `;
    const has = (...w: string[]) => w.some((x) => t.includes(x));
    if (has(' help ') || t.trim() === 'help') return HELP;
    if (has('duties', 'what do you do', 'what do you take care', 'take care of', 'how do you', 'rules')) return this.dutiesText();
    let topic: Topic;
    let body: string;
    const pet = this.named(t);
    if (has('fleet', 'everyone', 'all pets', 'all of them', 'board', 'siblings', 'brothers', 'family')) [topic, body] = ['status', this.fleetText()];
    else if (has('mourn', 'lesson', 'reflect', 'grief', 'learn', 'sorry', 'what went wrong')) [topic, body] = ['mourning', this.mourningText(pet)];
    else if (has('status', 'how is', "how's")) [topic, body] = ['status', this.statusText(pet)];
    else if (has('stat', 'numbers', 'how many', 'how fast', 'how well')) [topic, body] = ['stats', this.statsText()];
    else if (has(' needs', 'need right now', 'what does egbert need', 'open need') || (pet && has(' need '))) [topic, body] = ['needs', this.needsText(pet)];
    else if (has('last', 'recent', 'history', 'what did you do')) [topic, body] = ['last', this.lastText(pet)];
    else if (pet || has('egbert', ' pet', ' now', ' today', ' doing')) [topic, body] = ['status', this.statusText(pet)];
    else {
      // Free talk: with a voice Carebert answers in his own words and shows the status;
      // without one he shows the help list.
      const said = await this.voiced('talk', text);
      return said ? `${said}\n\n${this.statusText(null)}` : HELP;
    }
    const said = await this.voiced(topicHint ?? topic, text);
    return said ? `${said}\n\n${body}` : body;
  }

  private async voiced(topic: Topic, userText: string): Promise<string | null> {
    const voice = this.info.voice;
    if (!voice) return null;
    try {
      return await voice.say({ topic, facts: this.facts(), userText });
    } catch {
      return null; // a voice must never break an answer
    }
  }

  // The pets as they are now: for each slot, the one that lives there (the highest generation).
  private current(): StatusSnapshot[] {
    const bySlot = new Map<number, StatusSnapshot>();
    for (const s of this.stats.allStatuses()) {
      const have = bySlot.get(slotOf(s));
      if (!have || s.generation > have.generation) bySlot.set(slotOf(s), s);
    }
    return [...bySlot.values()].sort((a, b) => slotOf(a) - slotOf(b));
  }

  // The pet the text names, if any (names are matched whole-word, case-insensitively).
  private named(t: string): StatusSnapshot | null {
    for (const s of this.current()) {
      if (new RegExp(`\\b${s.name.toLowerCase().replace(/[^a-z0-9]/g, '')}\\b`).test(t.replace(/[^a-z0-9\s]/g, ''))) return s;
    }
    return null;
  }

  private line(s: StatusSnapshot, now: number): string {
    const m = this.stats.getMourning(s.petId);
    if (m) return `${s.name} (slot ${slotOf(s)}, generation ${s.generation}): DIED ${ago(now - m.diedAt)}; I am mourning and send no care`;
    const needs = needsFromStatus(s).map((n) => n.need);
    return (
      `${s.name} (slot ${slotOf(s)}, generation ${s.generation}, last heard ${ago(now - Date.parse(s.at))}): ${s.stage.toLowerCase()}, ` +
      `hunger ${s.hunger}/4, happiness ${s.happiness}/4, poop ${s.poop}, ${s.sick ? 'sick' : 'not sick'}, ${s.asleep ? 'asleep' : 'awake'}` +
      `${needs.length ? `; needs: ${needs.join(', ')}` : '; needs nothing'}`
    );
  }

  // Everything the voice may rely on, as plain lines from the database.
  private facts(): string {
    const now = (this.info.now ?? Date.now)();
    const lines: string[] = [];
    const pets = this.current();
    if (pets.length === 0) lines.push('MY PETS: I have not heard from any of them yet.');
    else {
      lines.push(`MY PETS (${pets.length}):`);
      for (const s of pets) lines.push(`- ${this.line(s, now)}`);
    }
    for (const m of this.stats.allMourning()) {
      lines.push(`MOURNING ${m.name} (generation ${m.generation}). MY LESSONS: ${m.lessons.join(' ')}`);
    }
    const sum = this.stats.summary();
    lines.push(`MY WORK: ${sum.needsSeen} needs seen, ${sum.actionsSent} care actions sent, ${sum.helped} clearly helped.`);
    const plea = this.stats.latestPlea();
    if (plea) lines.push(`THE LAST WORDS ABOUT A NEED (${plea.need}): "${plea.plea}"`);
    const recent = this.stats.recentActions(3).map((r) => `${r.action} for ${r.need} -> ${r.outcome ?? 'no answer yet'}`);
    if (recent.length) lines.push(`MY LATEST ACTIONS: ${recent.join('; ')}`);
    if (!this.info.kafkaConnected()) lines.push('I am not connected to Kafka at the moment.');
    return lines.join('\n');
  }

  private nameOf(petId: string): string {
    return this.stats.getStatus(petId)?.name ?? petId.slice(0, 8);
  }

  private statsText(): string {
    const s = this.stats.summary();
    if (s.actionsSent === 0 && s.needsSeen === 0) {
      return `Nothing to report yet: I have not seen a need or sent any care.${this.connectionNote()}`;
    }
    const list = (o: Record<string, number>) =>
      Object.entries(o)
        .map(([k, n]) => `${k} ${n}`)
        .join(', ') || 'none';
    const since = s.since ? ` since ${new Date(s.since).toISOString().slice(0, 16).replace('T', ' ')} UTC` : '';
    return [
      `**Care statistics**${since}`,
      '',
      `- Needs I have seen: ${s.needsSeen}`,
      `- Care actions sent: ${s.actionsSent} (${list(s.byAction)})`,
      `- For which needs: ${list(s.byNeed)}`,
      `- Answers from the pets: ${s.resultsReceived} of ${s.actionsSent}, outcomes: ${list(s.byOutcome)}`,
      `- Actions that clearly helped (outcome OK): ${s.helped}`,
      `- Average reaction time, need announced to care sent: ${dur(s.avgReactionMs)}`,
      `- Average round trip, care sent to the pet's answer: ${dur(s.avgRoundTripMs)}`,
      this.perPet(),
      this.connectionNote().trim(),
    ]
      .filter(Boolean)
      .join('\n');
  }

  private perPet(): string {
    const rows = this.stats.carePerPet();
    if (rows.length <= 1) return '';
    return `- Care per pet: ${rows.map((r) => `${this.nameOf(r.petId)} ${r.sent} sent, ${r.helped} helped`).join('; ')}`;
  }

  // The whole fleet on one board.
  private fleetText(): string {
    const pets = this.current();
    if (pets.length === 0) return `I have not heard from any pet yet.${this.connectionNote()}`;
    const now = (this.info.now ?? Date.now)();
    const mourned = pets.filter((p) => this.stats.getMourning(p.petId)).length;
    const needy = pets.filter((p) => !this.stats.getMourning(p.petId) && needsFromStatus(p).length > 0).length;
    return [
      `**The fleet** — ${pets.length} pet${pets.length === 1 ? '' : 's'}, ${needy} needing care${mourned ? `, ${mourned} mourned` : ''}`,
      '',
      ...pets.map((s) => {
        if (this.stats.getMourning(s.petId)) return `- 🕯 **${s.name}** · slot ${slotOf(s)} · died ${ago(now - (this.stats.getMourning(s.petId)?.diedAt ?? now))}`;
        const needs = needsFromStatus(s).map((n) => n.need);
        const flags = [s.sick ? 'sick' : null, s.asleep ? 'asleep' : null].filter(Boolean).join(', ');
        return `- **${s.name}** · slot ${slotOf(s)} · ${s.stage.toLowerCase()} · hunger ${hearts(s.hunger)} · fun ${hearts(s.happiness)}${flags ? ` · ${flags}` : ''} · ${needs.length ? `needs ${needs.join(', ')}` : 'content'}`;
      }),
    ].join('\n') + this.connectionNote();
  }

  private statusText(pet: StatusSnapshot | null = null): string {
    const pets = this.current();
    if (pets.length === 0) return `I have not heard from any pet yet.${this.connectionNote()}`;
    // With several pets and no name, show the board; with one pet, his card.
    if (!pet && pets.length > 1) return this.fleetText();
    const s = pet ?? pets[0]!;
    if (this.stats.getMourning(s.petId)) return `${this.mourningText(s)}${this.connectionNote()}`;
    const plea = this.stats.latestPlea(s.petId);
    const said = plea ? `\n\nLast thing ${s.name} said (${plea.need}, ${ago((this.info.now ?? Date.now)() - plea.at)}): “${plea.plea}”` : '';
    return `${this.statusCard(s)}${said}${this.connectionNote()}`;
  }

  // Mourning of one pet, or of everyone I am mourning.
  private mourningText(pet: StatusSnapshot | null = null): string {
    const all = pet ? [this.stats.getMourning(pet.petId)].filter((m): m is NonNullable<typeof m> => m !== null) : this.stats.allMourning();
    if (all.length === 0) return pet ? `I am not mourning ${pet.name}; as far as I know he is alive.` : 'I am not mourning anyone. As far as I know, the pets are alive.';
    const now = (this.info.now ?? Date.now)();
    return all
      .map((m) =>
        [
          `🕯 **I am mourning ${m.name}** (generation ${m.generation}, slot ${m.slot}), who died ${ago(now - m.diedAt)}.`,
          '',
          'I have stopped sending care to him. When my mourning period is over I ask for a new egg in his slot, and I start caring again when it hatches.',
          '',
          'What I take away from it:',
          ...m.lessons.map((l) => `- ${l}`),
        ].join('\n'),
      )
      .join('\n\n');
  }

  private statusCard(s: StatusSnapshot): string {
    const age = ago((this.info.now ?? Date.now)() - Date.parse(s.at));
    const flags = [s.sick ? 'sick' : null, s.asleep ? (s.lightOn ? 'asleep, light on' : 'asleep') : null].filter(Boolean).join(', ');
    return [
      `**${s.name}** · generation ${s.generation} · slot ${slotOf(s)} · ${s.stage.toLowerCase()}${s.breed ? ` (${s.breed})` : ''} — last heard ${age}`,
      `hunger ${hearts(s.hunger)}  happiness ${hearts(s.happiness)}  poop ${s.poop}  weight ${s.weight}${flags ? `  [${flags}]` : ''}`,
    ].join('\n\n');
  }

  private needsText(pet: StatusSnapshot | null = null): string {
    const all = this.current();
    if (!pet && all.length === 1) pet = all[0]!; // one pet: answer as for him
    const pets = pet ? [pet] : all;
    if (pets.length === 0) return `I have not heard from any pet yet.${this.connectionNote()}`;
    const out: string[] = [];
    for (const s of pets) {
      if (this.stats.getMourning(s.petId)) {
        if (pet) return `${s.name} needs nothing any more. I am mourning him; ask me \`lessons\`.`;
        continue;
      }
      const needs = needsFromStatus(s);
      if (needs.length === 0) {
        if (pet) return `${s.name} needs nothing right now.`;
        continue;
      }
      out.push(`${s.name} needs:`, '', ...needs.map((n) => `- ${n.need} (severity ${n.severity}) — I answer with ${ACTION_FOR_NEED[n.need] ?? 'nothing, he has passed'}`), '');
    }
    return out.length ? out.join('\n').trimEnd() : 'Nobody needs anything right now.';
  }

  private lastText(pet: StatusSnapshot | null = null): string {
    const rows = this.stats.recentActions(8, pet?.petId);
    if (rows.length === 0) return 'I have not sent any care yet.';
    const now = (this.info.now ?? Date.now)();
    const many = this.current().length > 1; // name the pet only when there is more than one
    return [
      'My latest care actions:',
      '',
      ...rows.map(
        (r) =>
          `- ${ago(now - r.sent_at)}: ${r.action} for ${many ? `${this.nameOf(r.pet_id)}'s ` : ''}${r.need} → ${r.outcome ?? 'waiting for an answer'}${r.message ? ` — ${this.nameOf(r.pet_id)}: “${r.message}”` : ''}`,
      ),
    ].join('\n');
  }

  private dutiesText(): string {
    const rules = Object.entries(ACTION_FOR_NEED)
      .map(([need, action]) => `- ${need} → ${action ?? 'nothing I can do'}`)
      .join('\n');
    return [
      'I look after Egbert and his brothers and sisters, and nobody else.',
      'I listen to their needs on Kafka (`egbert.needs`), keep their latest status (`egbert.status`),',
      'answer with care on `carebert.care` (to each pet\'s own partition, so only that pet reads it), and read their replies on `egbert.care-results`.',
      '',
      'What I do about each need:',
      '',
      rules,
      '',
      `While a pet sleeps I leave him alone, except to dim a light he left on, or, if he is in real trouble (sick, starving, very dirty), to switch the light ON so he wakes and I can treat him.`,
      '',
      `I wait ${this.info.careEnabled ? 'a short cooldown' : '(care is switched off)'} before trying the same need again, and I walk the rounds regularly to catch anything I missed, worst trouble first.`,
    ].join('\n');
  }

  private connectionNote(): string {
    return this.info.kafkaConnected() ? '' : '\n\n(Note: I am not connected to Kafka at the moment.)';
  }
}
