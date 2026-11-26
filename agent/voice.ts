// voice.ts — Carebert's voice, and the ONLY module that calls a model.
//
// The rules of the house, copied from Egbert: code decides WHAT is true (every
// number, every lesson comes from the database); the model only decides HOW
// Carebert says it, in one short paragraph placed above the facts. If the model
// is unconfigured, slow, rate-limited or over budget, Carebert simply answers
// without it. A 429 is never retried: on the AI Gateway it can mean an account
// spend limit that stops every agent in the account.

import OpenAI from 'openai';

import type { Logger } from './log.ts';

export type Topic = 'status' | 'stats' | 'needs' | 'last' | 'mourning' | 'talk';

export interface VoiceRequest {
  topic: Topic;
  facts: string; // everything the model may rely on, as plain lines
  userText?: string;
}

export interface CareVoice {
  // A short in-character paragraph, or null when there is no voice right now.
  say(req: VoiceRequest): Promise<string | null>;
}

export interface VoiceDeps {
  gatewayUrl: string | undefined;
  apiKey: string | undefined;
  model: string;
  maxCallsPerHour: number;
  cooldownMs: number;
  log: Logger;
  now?: () => number;
}

export function systemPrompt(topic: Topic): string {
  const mourning = topic === 'mourning';
  return [
    'You are Carebert, the caretaker of Egbert and his brothers and sisters, virtual pets who live in chat windows. You watch their needs and look after them over Kafka.',
    'Temperament: dutiful, gentle, a little anxious, with a dry, understated humour. You take your job seriously and yourself slightly less so.',
    mourning
      ? 'A pet has died. You are in mourning: sombre and honest, accountable for what went wrong, never joking at his expense.'
      : '',
    'HARD RULES:',
    `- Speak in the first person, plain text only (no markdown, no lists, no emoji). At most ${mourning ? 4 : 3} short sentences.`,
    '- Use ONLY the facts you are given. Never invent a number, a time, an event or a need. Do not repeat the numbers: they are shown below your words.',
    mourning ? '- Say what you will do differently next time, using only the lessons you are given.' : '',
    '- Never say you are an AI, a model or a program.',
    '- If asked something off-topic, deflect briefly and steer back to the pets and their care.',
  ]
    .filter(Boolean)
    .join('\n');
}

export class GatewayVoice implements CareVoice {
  private readonly client: OpenAI | null;
  private readonly d: VoiceDeps;
  private readonly now: () => number;
  private callTimes: number[] = [];
  private lastCall = 0;
  fallbackCount = 0;

  constructor(deps: VoiceDeps) {
    this.d = deps;
    this.now = deps.now ?? Date.now;
    if (deps.gatewayUrl && deps.apiKey) {
      this.client = new OpenAI({
        apiKey: deps.apiKey,
        baseURL: `${deps.gatewayUrl.replace(/\/$/, '')}/v1`, // the /v1 suffix is required
        maxRetries: 0, // MANDATORY: never retry a gateway 429
        timeout: 8_000, // answer fast or go without a voice
      });
    } else {
      this.client = null;
      deps.log.info('voice: gateway not configured, Carebert answers without a model');
    }
  }

  private skip(reason: string): null {
    this.fallbackCount += 1;
    this.d.log.warn(`voice: answering without the model (${reason}); total=${this.fallbackCount}`);
    return null;
  }

  async say(req: VoiceRequest): Promise<string | null> {
    if (!this.client) return null;
    const t = this.now();
    this.callTimes = this.callTimes.filter((x) => x > t - 3_600_000);
    if (this.callTimes.length >= this.d.maxCallsPerHour) return this.skip('hourly-cap');
    if (t - this.lastCall < this.d.cooldownMs) return this.skip('cooldown');
    this.callTimes.push(t);
    this.lastCall = t;
    try {
      const user = [req.facts, req.userText ? `THEY SAID: "${req.userText.slice(0, 300)}"` : ''].filter(Boolean).join('\n');
      const resp = await this.client.chat.completions.create({
        model: this.d.model,
        max_tokens: 200,
        temperature: 0.8,
        messages: [
          { role: 'system', content: systemPrompt(req.topic) },
          { role: 'user', content: user },
        ],
      });
      const text = resp.choices[0]?.message?.content?.trim();
      return text ? text : this.skip('empty-response');
    } catch (err) {
      const status = (err as { status?: number }).status;
      return this.skip(status === 429 ? 'rate-limited-429' : 'gateway-error');
    }
  }
}
