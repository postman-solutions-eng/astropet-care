// chat.ts — what Carebert says in chat. Deterministic: every number comes from
// the stats database, nothing is invented. Keywords are matched loosely.

import type { Stats } from './stats.ts';
import type { StatusSnapshot } from './kafka/contract.ts';
import { needsFromStatus } from './kafka/contract.ts';
import { ACTION_FOR_NEED } from './brain.ts';
import type { CareVoice, Topic } from './voice.ts';

export const HELP = [
  "I'm Carebert. I look after Egbert, a virtual pet, and I talk to him over Kafka.",
  '',
  'Ask me:',
  '',
  '- `stats` — how many needs I saw, what I did about them, how fast',
  '- `egbert` / `status` — how Egbert is doing, as far as I know',
  '- `needs` — what Egbert needs right now',
  '- `mourning` / `lessons` — when Egbert has died: how I am, and what I would do differently',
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
    if (has('mourn', 'lesson', 'reflect', 'grief', 'learn', 'sorry', 'what went wrong')) [topic, body] = ['mourning', this.mourningText()];
    else if (has('status', 'how is', "how's")) [topic, body] = ['status', this.statusText()];
    else if (has('stat', 'numbers', 'how many', 'how fast', 'how well')) [topic, body] = ['stats', this.statsText()];
    else if (has(' needs', 'need right now', 'what does egbert need', 'open need')) [topic, body] = ['needs', this.needsText()];
    else if (has('last', 'recent', 'history', 'what did you do')) [topic, body] = ['last', this.lastText()];
    else if (has('egbert', ' pet', ' now', ' today', ' doing')) [topic, body] = ['status', this.statusText()];
    else {
      // Free talk: with a voice Carebert answers in his own words and shows the status;
      // without one he shows the help list.
      const said = await this.voiced('talk', text);
      return said ? `${said}\n\n${this.statusText()}` : HELP;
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

  // Everything the voice may rely on, as plain lines from the database.
  private facts(): string {
    const now = (this.info.now ?? Date.now)();
    const lines: string[] = [];
    const s = this.stats.getStatus();
    const m = this.stats.getMourning();
    if (s) {
      lines.push(
        `EGBERT (last heard ${ago(now - Date.parse(s.at))}): ${s.stage.toLowerCase()}, generation ${s.generation}, hunger ${s.hunger}/4, happiness ${s.happiness}/4, ` +
          `poop ${s.poop}, ${s.sick ? 'sick' : 'not sick'}, ${s.asleep ? 'asleep' : 'awake'}`,
      );
    } else {
      lines.push('EGBERT: I have not heard from him yet.');
    }
    if (m) {
      lines.push(`HE HAS DIED: ${m.name} (generation ${m.generation}) died ${ago(now - m.diedAt)}. I have stopped sending care and am mourning.`);
      lines.push(`MY LESSONS: ${m.lessons.join(' ')}`);
    }
    const sum = this.stats.summary();
    lines.push(`MY WORK: ${sum.needsSeen} needs seen, ${sum.actionsSent} care actions sent, ${sum.helped} clearly helped.`);
    const plea = this.stats.latestPlea();
    if (plea) lines.push(`HIS LAST WORDS ABOUT A NEED (${plea.need}): "${plea.plea}"`);
    const recent = this.stats.recentActions(3).map((r) => `${r.action} for ${r.need} -> ${r.outcome ?? 'no answer yet'}`);
    if (recent.length) lines.push(`MY LATEST ACTIONS: ${recent.join('; ')}`);
    if (!this.info.kafkaConnected()) lines.push('I am not connected to Kafka at the moment.');
    return lines.join('\n');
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
      `- Answers from Egbert: ${s.resultsReceived} of ${s.actionsSent}, outcomes: ${list(s.byOutcome)}`,
      `- Actions that clearly helped (outcome OK): ${s.helped}`,
      `- Average reaction time, need announced to care sent: ${dur(s.avgReactionMs)}`,
      `- Average round trip, care sent to Egbert's answer: ${dur(s.avgRoundTripMs)}`,
      this.connectionNote().trim(),
    ]
      .filter(Boolean)
      .join('\n');
  }

  private statusText(): string {
    const s = this.stats.getStatus();
    if (!s) return `I have not heard from Egbert yet.${this.connectionNote()}`;
    if (this.stats.getMourning()?.petId === s.petId) return `${this.mourningText()}${this.connectionNote()}`;
    const plea = this.stats.latestPlea();
    const said = plea ? `\n\nLast thing he said (${plea.need}, ${ago((this.info.now ?? Date.now)() - plea.at)}): “${plea.plea}”` : '';
    return `${this.statusCard(s)}${said}${this.connectionNote()}`;
  }

  // Shown instead of the status card while the pet is dead.
  private mourningText(): string {
    const m = this.stats.getMourning();
    if (!m) return 'I am not mourning anyone. As far as I know, the pet is alive.';
    const when = ago((this.info.now ?? Date.now)() - m.diedAt);
    return [
      `🕯 **I am mourning ${m.name}** (generation ${m.generation}), who died ${when}.`,
      '',
      'I have stopped sending care. I will start again when a new egg hatches.',
      '',
      'What I take away from it:',
      ...m.lessons.map((l) => `- ${l}`),
    ].join('\n');
  }

  private statusCard(s: StatusSnapshot): string {
    const age = ago((this.info.now ?? Date.now)() - Date.parse(s.at));
    const flags = [s.sick ? 'sick' : null, s.asleep ? (s.lightOn ? 'asleep, light on' : 'asleep') : null].filter(Boolean).join(', ');
    return [
      `**${s.name}** · generation ${s.generation} · ${s.stage.toLowerCase()}${s.breed ? ` (${s.breed})` : ''} — last heard ${age}`,
      `hunger ${hearts(s.hunger)}  happiness ${hearts(s.happiness)}  poop ${s.poop}  weight ${s.weight}${flags ? `  [${flags}]` : ''}`,
    ].join('\n\n');
  }

  private needsText(): string {
    const s = this.stats.getStatus();
    if (!s) return `I have not heard from Egbert yet.${this.connectionNote()}`;
    if (this.stats.getMourning()?.petId === s.petId) return `${s.name} needs nothing any more. I am mourning him; ask me \`lessons\`.`;
    const needs = needsFromStatus(s);
    if (needs.length === 0) return `${s.name} needs nothing right now.`;
    return [
      `${s.name} needs:`,
      '',
      ...needs.map((n) => `- ${n.need} (severity ${n.severity}) — I answer with ${ACTION_FOR_NEED[n.need] ?? 'nothing, he has passed'}`),
    ].join('\n');
  }

  private lastText(): string {
    const rows = this.stats.recentActions(8);
    if (rows.length === 0) return 'I have not sent any care yet.';
    const now = (this.info.now ?? Date.now)();
    return [
      'My latest care actions:',
      '',
      ...rows.map(
        (r) =>
          `- ${ago(now - r.sent_at)}: ${r.action} for ${r.need} → ${r.outcome ?? 'waiting for an answer'}${r.message ? ` — Egbert: “${r.message}”` : ''}`,
      ),
    ].join('\n');
  }

  private dutiesText(): string {
    const rules = Object.entries(ACTION_FOR_NEED)
      .map(([need, action]) => `- ${need} → ${action ?? 'nothing I can do'}`)
      .join('\n');
    return [
      'I look after Egbert and nobody else.',
      'I listen to his needs on Kafka (`egbert.needs`), keep his latest status (`egbert.status`),',
      'answer with care on `carebert.care`, and read his replies on `egbert.care-results`.',
      '',
      'What I do about each need:',
      '',
      rules,
      '',
      `While he sleeps I leave him alone, except to dim a light he left on, or, if he is in real trouble (sick, starving, very dirty), to switch the light ON so he wakes and I can treat him.`,
      '',
      `I wait ${this.info.careEnabled ? 'a short cooldown' : '(care is switched off)'} before trying the same need again, and I walk the rounds regularly to catch anything I missed.`,
    ].join('\n');
  }

  private connectionNote(): string {
    return this.info.kafkaConnected() ? '' : '\n\n(Note: I am not connected to Kafka at the moment.)';
  }
}
