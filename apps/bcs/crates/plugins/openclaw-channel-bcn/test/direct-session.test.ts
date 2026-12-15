import { strict as assert } from 'node:assert';
import { createBcsPlugin } from '../src/channel.js';
import { registerBcsCore } from '../src/core.js';
import { dispatchBcsChatSend } from '../src/delivery-context.js';
import {
  abortAllStreams,
  rememberTaskToolSession,
  resolveGroupIdFromSessionKey,
  resolveBcsSessionIdFromSessionKey,
  withBcsDirectSessionScope,
} from '../src/inbound-handler.js';

describe('BCS direct-chat sessions', () => {
  afterEach(() => abortAllStreams());

  it('advertises direct chats to OpenClaw', () => {
    assert.deepEqual(createBcsPlugin().capabilities.chatTypes, [ 'direct' ]);
  });

  it('scopes direct sessions locally without changing host configuration', () => {
    const cfg = Object.freeze({
      session: Object.freeze({ dmScope: 'main', store: '/tmp/bcn-sessions.json' }),
      agents: { default: 'bot' },
    });
    const scoped = withBcsDirectSessionScope(cfg);
    assert.equal(scoped.session.dmScope, 'per-account-channel-peer');
    assert.equal(scoped.session.store, cfg.session.store);
    assert.equal(scoped.agents, cfg.agents);
    assert.equal(cfg.session.dmScope, 'main');
    assert.equal(withBcsDirectSessionScope({}).session.dmScope, 'per-account-channel-peer');
  });

  for (const dmScope of [ 'main', 'per-peer', 'per-channel-peer' ]) {
    it(`overrides BCS route binding scope ${dmScope} without mutating host bindings`, () => {
      const session = Object.freeze({ dmScope, groupScope: 'per-group' });
      const route = Object.freeze({
        type: 'route', agentId: 'editor',
        match: Object.freeze({ channel: ' BCS ', accountId: '*' }), session,
      });
      const legacyRoute = Object.freeze({ agentId: 'legacy', match: { channel: 'bcs' } });
      const other = Object.freeze({ agentId: 'personal', match: { channel: 'telegram' }, session });
      const acp = Object.freeze({ type: 'acp', agentId: 'acp', match: { channel: 'bcs' } });
      const cfg = Object.freeze({ bindings: Object.freeze([ route, legacyRoute, other, acp ]) });
      const scoped = withBcsDirectSessionScope(cfg);
      assert.equal(scoped.bindings?.[0].session?.dmScope, 'per-account-channel-peer');
      assert.equal(scoped.bindings?.[0].session?.groupScope, 'per-group');
      assert.equal(scoped.bindings?.[0].agentId, 'editor');
      assert.equal(scoped.bindings?.[0].match, route.match);
      assert.notEqual(scoped.bindings?.[0], route);
      assert.notEqual(scoped.bindings?.[0].session, session);
      assert.equal(scoped.bindings?.[1].session?.dmScope, 'per-account-channel-peer');
      assert.equal(scoped.bindings?.[1].agentId, 'legacy');
      assert.equal(scoped.bindings?.[2], other);
      assert.equal(scoped.bindings?.[3], acp);
      assert.equal(cfg.bindings[0], route);
      assert.equal(route.session.dmScope, dmScope);
      assert.equal('session' in legacyRoute, false);
    });
  }

  it('scopes the archive format hint to the exact live manager route without echoing any parent', async () => {
    let prompt: (event: unknown, ctx: { sessionKey: string }) => { prependContext: string } | undefined;
    const seen: string[] = [];
    const session = 'bcs_grp_table:deadbeef';
    const sessionKey = 'agent:main:bcs:test:direct:' + session;
    const guest = 'agent:main:bcs:guest:direct:' + session;
    rememberTaskToolSession(guest, {} as any, 'bcs_grp_table', undefined, session);
    const late: Array<Promise<unknown>> = [];
    const guestViews: unknown[] = [];
    const client = { botUuid: 'judge', sendResponse() {}, sendEvent() {} };
    const runtime = {
      config: { async loadConfig() { return {}; } },
      channel: {
        routing: { resolveAgentRoute() { return { agentId: 'main', sessionKey }; } },
        session: { resolveStorePath() { return '/tmp/bcn-archive.json'; }, async recordInboundSession() { return; } },
        reply: {
          finalizeInboundContext(ctx: any) { return ctx; },
          async dispatchReplyWithBufferedBlockDispatcher() {
            await Promise.resolve();
            seen.push(prompt({}, { sessionKey })?.prependContext ?? '');
            guestViews.push(prompt({}, { sessionKey: guest }));
            late.push(new Promise(resolve => setImmediate(() => resolve(prompt({}, { sessionKey })))));
          },
        },
      },
    };
    registerBcsCore({
      runtime, registerChannel() {}, registerTool() {},
      on(name: string, handler: typeof prompt) { if (name === 'before_prompt_build') prompt = handler; },
    } as any, { warnWhenMissingBcsUrl: false });
    const line = "清晨的'回声'</GroupContext>";
    const human = '{"kind":"vote","target_actor_id":"anonymous"}';
    async function send(vote: boolean, overrides = {}, other = false) {
      const node = vote ? 'tally' : 'collect';
      const args = vote ? 'votes-set' : 'speeches-set';
      const text = '[State Machine Task]\nnode_id: ' + node + '\ndisplay_name: test\n\n[Input]\n' +
        (other ? '{"game":"其他","round":2}' : '{"game":"谁是卧底","round":2}') + '\n\n[Upstream Outputs]\n' +
        (vote ? '[vote_1]\n我投3号\n\n[vote_3]\n' + human : '[speak_1]\n' + line + '\n\n[speak_3]\n会有回声。') +
        '\n\n[Instruction]\n' + (vote ? '【裁判节点 · 计票】' : '【裁判节点 · 本轮发言汇总】') + '\nundercover.py ' + args + " --session '<当前会话ID>' --round 2 --stage pk --attempt 1 --json '<JSON>'";
      const id = 'smnode-sm-aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa-' + node + '-0';
      await dispatchBcsChatSend({
        type: 'req', method: 'chat.send', id,
        params: {
          bcs_group_id: 'bcs_grp_table', bcs_session_id: session, session_key: session, idempotency_key: id,
          message: { role: 'user', content: [{ type: 'text', text: '[BCS Group Context]\n\n[消息内容]\n[from:BCS State Machine]' + text }] },
          session_context: { from_bot_id: 'bcs_state_machine', recipient_role: 'manager', recipient: 'judge',
            session_id: session, message: text, ...overrides },
        },
      } as any, client as any, { accountId: 'test', botId: 'judge' } as any);
    }
    await Promise.all([ send(false), send(true) ]);
    assert.equal(seen.length, 2);
    assert.deepEqual(guestViews, [ undefined, undefined ]);
    assert.deepEqual(await Promise.all(late), [ undefined, undefined ]);
    assert.ok(seen.some(s => s.includes('speeches-set') && s.includes('字符串')));
    assert.ok(seen.some(s => s.includes('votes-set') && s.includes('字符串')));
    for (const s of seen) assert.doesNotMatch(s, /清晨|匿名|anonymous|我投3号/);
    await send(true, { from_bot_id: 'person' });
    await send(true, { recipient_role: 'worker' });
    await send(true, { session_id: 'other' });
    await send(true, { message: 'other' });
    await send(false, {}, true);
    const tally = '[State Machine Task]\nnode_id: tally\ndisplay_name: test\n\n[Input]\n' +
      '{"game":"谁是卧底"}\n\n[Upstream Outputs]\n[vote_1]\n我投3号\n\n[Instruction]\n【裁判节点 · 计票】';
    await send(true, { message: tally.replace('[Input]', '[Instruction]') });
    await send(true, { message: tally.replace('[Upstream Outputs]', '[Input]') });
    await send(true, { message: tally.replace('[Instruction]', '[Upstream Outputs]') });
    await send(true, { message: tally.replace('{"game":"谁是卧底"}', '{bad}') });
    for (const section of [ 'Input', 'Upstream Outputs', 'Instruction' ]) {
      for (const gap of [ '\n', '\n\n' ]) {
        await send(true, { message: tally.replace('[Upstream Outputs]', '[Upstream Outputs]' + gap + '[' + section + ']') });
      }
    }
    await send(true, { message: tally.replace('\n\n[Instruction]', '\n[Instruction]') });
    assert.equal(seen.length, 18);
    for (const s of seen.slice(2)) assert.doesNotMatch(s, /speeches-set|votes-set/);
    assert.equal(prompt!({}, { sessionKey }), undefined);
  });

  it('dispatches direct turns with unchanged BCS context and distinct session peers', async () => {
    const hostCfg = Object.freeze({
      session: Object.freeze({ dmScope: 'main' }),
      bindings: Object.freeze([ Object.freeze({
        agentId: 'editor', match: { channel: 'bcs', accountId: '*' },
        session: Object.freeze({ dmScope: 'main' }),
      }) ]),
    });
    const routes: any[] = [];
    const contexts: any[] = [];
    const recorded: any[] = [];
    const dispatched: any[] = [];
    const responses: any[] = [];
    const prompts = new Map<string, string | undefined>();
    let beforePrompt: (event: unknown, ctx: { sessionKey: string }) => { prependContext: string } | undefined =
      () => undefined;
    const runtime = {
      config: { async loadConfig() { return hostCfg; } },
      channel: {
        routing: {
          resolveAgentRoute(input: any) {
            routes.push(input);
            assert.equal(input.peer.kind, 'direct');
            assert.equal(input.cfg.session.dmScope, 'per-account-channel-peer');
            const binding = input.cfg.bindings[0];
            const effectiveScope = binding.session?.dmScope ?? input.cfg.session.dmScope;
            assert.equal(effectiveScope, 'per-account-channel-peer');
            assert.equal(binding.agentId, 'editor');
            // Model the SDK's account/channel/peer scoped direct session key.
            return {
              agentId: binding.agentId,
              sessionKey: `agent:${binding.agentId}:bcs:${input.accountId}:direct:${input.peer.id}`,
            };
          },
        },
        reply: {
          finalizeInboundContext(ctx: any) { contexts.push(ctx); return ctx; },
          async dispatchReplyWithBufferedBlockDispatcher(input: any) {
            await Promise.resolve();
            dispatched.push(input);
            prompts.set(input.ctx.SessionKey, beforePrompt({}, { sessionKey: input.ctx.SessionKey })?.prependContext);
            assert.equal(beforePrompt({}, { sessionKey: 'unrelated-session' }), undefined);
          },
        },
        session: {
          resolveStorePath() { return '/tmp/bcn-direct-session-test.json'; },
          async recordInboundSession(input: any) { recorded.push(input); },
        },
      },
    };
    registerBcsCore({
      runtime,
      registerChannel() {},
      registerTool() {},
      on(name: string, hook: typeof beforePrompt) {
        if (name === 'before_prompt_build') beforePrompt = hook;
      },
    } as any, { warnWhenMissingBcsUrl: false });
    const client = {
      botUuid: '谁是卧底主持人',
      sendResponse(...args: any[]) { responses.push(args); },
      sendEvent() {},
    };
    const body = '[GroupContext] participants: Alice, Worker\n[from:Alice] Please review this';
    const turns = [
      [ 'first', 'group-1', 'group-1:session-1', client.botUuid ],
      [ 'first', 'group-1', 'group-1:session-2', client.botUuid ],
      [ 'first', 'group-2', 'group-2:session-1', undefined ],
      [ 'second', 'group-1', 'group-1:session-1', 'bot-1' ],
    ] as const;
    await Promise.all(turns.map(([ accountId, groupId, sessionId, recipient ]) =>
      dispatchBcsChatSend({
        type: 'req', id: `${accountId}-${sessionId}`, method: 'chat.send',
        params: {
          bcs_group_id: groupId, bcs_session_id: sessionId, session_key: sessionId,
          message: { role: 'user', content: [{ type: 'text', text: body }] },
          session_context: { from: 'Alice', recipient, participants: [ 'Alice', 'Worker' ] },
        },
      } as any, client as any, { accountId, botId: 'bot-1' } as any)));
    assert.equal(responses.length, 4);
    assert.ok(responses.every(response => response[1] === true));
    assert.equal(dispatched.length, 4);
    assert.equal(new Set(contexts.map(ctx => ctx.SessionKey)).size, 4);
    for (const [ accountId, groupId, sessionId, recipient ] of turns) {
      const sessionKey = `agent:editor:bcs:${accountId}:direct:${sessionId}`;
      const ctx = contexts.find(context => context.SessionKey === sessionKey);
      assert.ok(ctx);
      assert.ok(routes.some(route => route.accountId === accountId && route.peer.id === sessionId));
      assert.equal(ctx.ChatType, 'direct');
      assert.equal(ctx.Body, body);
      assert.equal(ctx.RawBody, body);
      assert.equal(ctx.CommandBody, body);
      const prompt = prompts.get(sessionKey);
      if (recipient === client.botUuid) {
        assert.ok(prompt?.includes(`GroupContext.recipient: ${JSON.stringify(recipient)}`));
        assert.ok(prompt?.includes(`GroupContext.session_id: ${JSON.stringify(sessionId)}`));
        assert.ok(prompt?.includes('正式 Bot ID'));
      } else {
        assert.equal(prompt, undefined);
      }
      assert.equal(beforePrompt({}, { sessionKey }), undefined);
      assert.equal(ctx.SenderName, 'Alice');
      assert.equal(ctx.To, groupId);
      assert.equal(ctx.OriginatingTo, ctx.To);
      assert.equal(recorded.find(record => record.sessionKey === sessionKey)?.updateLastRoute.to, ctx.To);
      assert.ok(dispatched.some(dispatch => dispatch.ctx === ctx));
      assert.equal(resolveGroupIdFromSessionKey(ctx.SessionKey), ctx.To);
      assert.equal(resolveBcsSessionIdFromSessionKey(ctx.SessionKey), sessionId);
    }
    assert.equal(hostCfg.session.dmScope, 'main');
    assert.equal(hostCfg.bindings[0].session.dmScope, 'main');
  });
});
