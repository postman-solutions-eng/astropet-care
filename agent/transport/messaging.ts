// transport/messaging.ts — the chat boundary, implemented against
// @astropods/adapter-core's AgentAdapter handed to serve(). Same shape as
// Egbert's: it turns a turn into text, asks CareChat, and streams the reply.

import { serve } from '@astropods/adapter-core';
import type { AgentAdapter, FeedbackEvent, StreamHooks, StreamOptions } from '@astropods/adapter-core';

import type { CareChat } from '../chat.ts';
import type { Logger } from '../log.ts';

export class CareAdapter implements AgentAdapter {
  readonly name = 'Carebert';

  private readonly chat: CareChat;
  private readonly log: Logger;

  constructor(chat: CareChat, log: Logger) {
    this.chat = chat;
    this.log = log;
  }

  async stream(prompt: string, hooks: StreamHooks, options: StreamOptions): Promise<void> {
    try {
      hooks.onStatusUpdate({ status: 'THINKING' });
      hooks.onChunk(await this.chat.handle(prompt));
      hooks.onFinish();
    } catch (err) {
      this.log.error('turn failed', { err: String(err), conversationId: options.conversationId });
      hooks.onError(err instanceof Error ? err : new Error(String(err)));
    }
  }

  getConfig() {
    return {
      systemPrompt:
        'Carebert looks after Egbert, a virtual pet, over Kafka. Ask for stats, egbert, needs, last, or duties.',
      tools: [],
      supportsFiles: false,
    };
  }

  onFeedback(feedback: FeedbackEvent): void {
    this.log.info('feedback', { kind: feedback.kind, responseId: feedback.responseId });
  }
}

export function startMessaging(chat: CareChat, log: Logger): CareAdapter {
  const adapter = new CareAdapter(chat, log);
  serve(adapter);
  return adapter;
}
