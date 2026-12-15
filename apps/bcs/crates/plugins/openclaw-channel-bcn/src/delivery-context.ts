import { AsyncLocalStorage } from 'node:async_hooks';
import { handleChatSend, ownsBcsDelivery, resolveChatRunId } from './inbound-handler.js';
import { undercoverArchiveHint } from './undercover-hint.js';
import type { ChatSendParams } from './types.js';

interface BcsDelivery {
  sessionId: string;
  recipient: string;
  hint?: string;
  matches?: (key: string) => boolean;
}

// Prompt hooks can run concurrently for different channels, accounts and turns.
const activeDelivery = new AsyncLocalStorage<BcsDelivery | undefined>();

export async function dispatchBcsChatSend(...args: Parameters<typeof handleChatSend>): Promise<void> {
  const [ request, client ] = args;
  const params = request.params as Partial<ChatSendParams> | undefined;
  const session = params?.bcs_session_id;
  const recipient = params?.session_context?.recipient;
  if (!params || typeof session !== 'string' || !session.trim() || !recipient || recipient !== client.botUuid) {
    return activeDelivery.run(undefined, () => handleChatSend(...args));
  }
  const sessionId = session.trim();
  const id = resolveChatRunId(request.id, params.idempotency_key);
  const delivery: BcsDelivery = {
    sessionId, recipient, hint: undercoverArchiveHint(params, id),
    matches: key => ownsBcsDelivery(id, client, key, sessionId),
  };
  try {
    await activeDelivery.run(delivery, () => handleChatSend(...args));
  } finally {
    // Timers spawned by the engine can outlive this dispatch.
    delivery.matches = undefined;
  }
}

export function bcsDeliveryPrompt(sessionKey?: string): { prependContext: string } | undefined {
  const delivery = activeDelivery.getStore();
  if (!sessionKey || !delivery?.matches?.(sessionKey)) return;
  return {
    prependContext: [
      '<GroupContext>',
      `GroupContext.session_id: ${JSON.stringify(delivery.sessionId)}`,
      `GroupContext.recipient: ${JSON.stringify(delivery.recipient)}`,
      '你的身份是上述 recipient。它是本次 BCS 投递的正式 Bot ID，已与 bot.connect 返回的 bot_uuid 核对，可以与显示名相同。',
      '</GroupContext>',
      ...(delivery.hint ? [ delivery.hint ] : []),
    ].join('\n'),
  };
}
