// grammY-плагін UBN: bot.use(ubn({ apiKey })) — і бот уже в мережі.
//
// Що робить сам, без жодного коду в боті:
//  • рахує активність кожного групового чату (апдейти за останні 10 хв → activity 0–100);
//  • раз на хвилину оголошує бота в цих чатах (PUT /presence/batch, пачками по 50, у межах лімітів);
//  • чати без руху оголошує рідко, з довгим строком життя, тож мережа не засмічується;
//  • перестає оголошувати чат, з якого бота вигнали;
//  • якщо UBN тимчасово недоступний — чекає й доганяє, стан переживає перезапуск.
// У контексті з'являється лише ctx.ubn з кількома методами.
import type { Context, MiddlewareFn } from "grammy";
import { createNetwork, type UbnContextApi, type UbnNetworkOptions } from "./network.js";

export type UbnPluginOptions = UbnNetworkOptions;
export type UbnFlavor = { ubn: UbnContextApi };

export function ubn<C extends Context>(opts: UbnPluginOptions) {
  const net = createNetwork(opts);

  // без async: зайвий проміс і мікрозадача на кожен апдейт не потрібні
  const middleware: MiddlewareFn<C & UbnFlavor> = (ctx, next) => {
    // звичайне повідомлення — найчастіший апдейт: беремо чат і автора напряму, без довгих гетерів контексту
    const msg = ctx.update.message;
    if (msg !== undefined) {
      const chat = msg.chat;
      // службове повідомлення про вихід самого бота або переїзд групи в супергрупу: цього чату для нас більше немає
      // (інакше воно, прийшовши після my_chat_member, знову завело б чат на тиждень)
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
      // restricted з is_member: false — бота в чаті вже немає, як і після left/kicked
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
    /** Відправити накопичене зараз. */
    flush: net.flush,
    /** Перед bot.stop(): відправити й зберегти все. */
    stop: net.stop,
    /** Забути всю статистику чатів, кеш і чергу (файл теж). */
    reset: net.reset,
  });
}
