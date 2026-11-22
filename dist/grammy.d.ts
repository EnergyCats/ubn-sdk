import type { Context, MiddlewareFn } from "grammy";
import { type UbnContextApi, type UbnNetworkOptions } from "./network.js";
export type UbnPluginOptions = UbnNetworkOptions;
export type UbnFlavor = {
    ubn: UbnContextApi;
};
export declare function ubn<C extends Context>(opts: UbnPluginOptions): MiddlewareFn<C & UbnFlavor> & {
    net: {
        client: import("./client.js").UbnClient;
        seen: (chatId: string | number, chatType?: string, userId?: number, weight?: number) => void;
        left: (chatId: string | number, chatType?: string) => void;
        chat: (chatId: string | number | undefined, chatType?: string | undefined) => UbnContextApi;
        visit: (chatId: string | number | undefined, chatType?: string, userId?: number) => UbnContextApi;
        flush: () => Promise<void>;
        stop(): Promise<void>;
        reset(): Promise<void>;
    };
    client: import("./client.js").UbnClient;
    /** Відправити накопичене зараз. */
    flush: () => Promise<void>;
    /** Перед bot.stop(): відправити й зберегти все. */
    stop: () => Promise<void>;
    /** Забути всю статистику чатів, кеш і чергу (файл теж). */
    reset: () => Promise<void>;
};
