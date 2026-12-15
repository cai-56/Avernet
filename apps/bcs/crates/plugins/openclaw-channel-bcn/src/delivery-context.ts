import { AsyncLocalStorage } from 'node:async_hooks';
import { handleChatSend, ownsBcsDelivery, resolveChatRunId } from './inbound-handler.js';
import type { ChatSendParams } from './types.js';

interface BcsDelivery {
  sessionId: string;
  recipient: string;
  hint?: string;
  matches?: (key: string) => boolean;
}

// Static format reminders only. Never repeat an upstream artifact, actor ID or
// card in the header. The manager still submits the original command itself.
function archiveHint(params: Partial<ChatSendParams>, id: string) {
  const ctx = params.session_context;
  if (ctx?.from_bot_id !== 'bcs_state_machine' || ctx.recipient_role !== 'manager' ||
      ctx.session_id !== params.bcs_session_id || typeof ctx.message !== 'string') return;
  const node = /^smnode-sm-[a-f0-9-]{36}-(collect|tally)-\d+$/.exec(id)?.[1];
  if (!node || !ctx.message.startsWith('[State Machine Task]\nnode_id: ' + node + '\n')) return;
  const parts = ctx.message.split(/\n\n\[(?:Input|Upstream Outputs|Instruction)\]\n/);
  if (parts.length !== 4) return;
  try {
    if (JSON.parse(parts[1])?.game !== '谁是卧底') return;
  } catch {
    return;
  }
  if (node === 'collect' && parts[3].startsWith('【裁判节点 · 本轮发言汇总】')) {
    return 'speeches-set --json 的键是座号字符串，值仅为对应 [speak_N] 下的原话字符串。不要复制 history 中的 player/text 对象。只播报裁判返回的遮蔽文本。';
  }
  if (node === 'tally' && parts[3].startsWith('【裁判节点 · 计票】')) {
    return 'votes-set --json 逐席提交 [vote_N] 下的原文字符串，保留原标点和空格，不转成座号或身份 ID。结构化人类票也作为完整字符串。';
  }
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
    sessionId, recipient, hint: archiveHint(params, id),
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
