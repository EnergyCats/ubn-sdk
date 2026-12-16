// grammY plugin for UBN: bot.use(ubn({ apiKey })) and the bot is already in the network.
//
// What it does by itself, with no code in the bot:
//  • counts activity of every group chat (updates over the last 10 min → activity 0–100)
//  • announces the bot in those chats once a minute (PUT /presence/batch, in batches of 50, within the limits)
//  • announces quiet chats rarely and with a long lifetime, so the network doesn't fill up
//  • stops announcing a chat the bot was kicked from
//  • if UBN is temporarily unavailable, waits and catches up. State survives a restart.
// Only ctx.ubn with a few methods appears in the context.
import type { Context, MiddlewareFn } from "grammy";
import { createNetwork, type UbnContextApi, type UbnNetworkOptions } from "./network.js";

export type UbnPluginOptions = UbnNetworkOptions;
export type UbnFlavor = { ubn: UbnContextApi };

export function ubn<C extends Context>(opts: UbnPluginOptions) {
  const net = createNetwork(opts);

  // no async: an extra promise and microtask on every update aren't needed
  const middleware: MiddlewareFn<C & UbnFlavor> = (ctx, next) => {
    // a regular message is the most common update: take the chat and author directly, without the long context getters
    const msg = ctx.update.message;
    if (msg !== undefined) {
      const chat = msg.chat;
      // service message about the bot itself leaving or a group migrating to a supergroup: this chat is gone for us
      // (otherwise, arriving after my_chat_member, it would register the chat again for a week)
      const gone = msg.left_chat_member;
      if ((gone !== undefined && gone.id === ctx.me.id) || msg.migrate_to_chat_id !== undefined) {
        net.left(chat.id, chat.type);
        ctx.ubn = net.chat(chat.id, chat.type);
        return next();
      }
      ctx.ubn = net.visit(chat.id, chat.type, msg.from?.id);
      return next();
    }
    const chat = ctx.chat;
    if (chat === undefined) {
      ctx.ubn = net.chat(undefined);
      return next();
    }
    const my = ctx.update.my_chat_member;
    if (my !== undefined) {
      const now = my.new_chat_member;
      // restricted with is_member: false means the bot is no longer in the chat, same as after left/kicked
      if (now.status === "left" || now.status === "kicked" || (now.status === "restricted" && now.is_member === false)) {
        net.left(chat.id, chat.type);
        ctx.ubn = net.chat(chat.id, chat.type);
        return next();
      }
    }
    ctx.ubn = net.visit(chat.id, chat.type, ctx.from?.id);
    return next();
  };

  return Object.assign(middleware, {
    net,
    client: net.client,
    /** Send what has accumulated now. */
    flush: net.flush,
    /** Before bot.stop(): send and save everything. */
    stop: net.stop,
    /** Forget all chat statistics, the cache and the queue (the file too). */
    reset: net.reset,
  });
}
