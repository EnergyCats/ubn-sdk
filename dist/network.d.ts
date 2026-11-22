import { UbnClient, type Level, type PresenceRecord, type UbnClientOptions } from "./client.js";
export interface ChatStats {
    chatId: string;
    /** 0–100 */
    activity: number;
    /** Апдейтів за останні 10 хвилин */
    recentEvents: number;
    /** Апдейтів за поточну добу (UTC) */
    eventsToday: number;
    /** Різних користувачів за добу (лише кількість, айді нікуди не йдуть) */
    usersToday: number;
}
export interface UbnNetworkOptions extends UbnClientOptions {
    apiKey: string;
    /** Рівень записів. 1: тільки activity. 2: + eventsToday, usersToday. 3: + те, що поверне data(). */
    level?: Level;
    /** Додаткові поля для запису чату (зливаються поверх автоматичних). */
    data?: (stats: ChatStats) => Record<string, unknown> | undefined;
    /** capability для записів, щоб читачі отримали schemaRef. */
    capability?: string;
    /** Як часто відправляти оголошення, секунд. Дефолт 60. */
    flushEverySec?: number;
    /** Скільки секунд «тихий» чат вважається нашим після останнього руху. Дефолт 7 днів. */
    forgetAfterSec?: number;
    /** Типи чатів, які оголошувати. Дефолт: group, supergroup. */
    chatTypes?: Array<"private" | "group" | "supergroup" | "channel">;
    /** Скільки секунд кешувати сусідів чату. Дефолт 60. */
    neighborsCacheSec?: number;
    /**
     * Офлайн-режим і збереження стану (успадковано від клієнта): дефолт ".ubn-cache.json".
     * Якщо UBN не відповідає, оголошення чекають у черзі, а neighbors() віддає останню відому відповідь.
     * false — вимкнути, "memory" — лише в пам'яті.
     */
    /** Куди писати помилки фонової відправки. Дефолт console.warn. */
    onError?: (err: unknown) => void;
}
export interface UbnContextApi {
    /** Інші агенти мережі в цьому чаті. Порожньо, поки наше оголошення «дозріває» (~1–2 хв). */
    neighbors(): Promise<PresenceRecord[]>;
    /** Чи є в цьому чаті агент з таким publicId. */
    has(publicId: string): Promise<boolean>;
    /** Додати вагу події (напр. зіграна гра рахується як 5 повідомлень). */
    track(weight?: number): void;
    /** Поточна статистика чату, яку бачить мережа. */
    stats(): ChatStats | undefined;
    /** Повний клієнт для всього іншого: гранти, Storage, схеми, пошук. */
    client: UbnClient;
}
export declare function createNetwork(opts: UbnNetworkOptions): {
    client: UbnClient;
    /** Викликайте на кожен апдейт: чат, тип чату, хто написав. */
    seen: (chatId: string | number, chatType?: string, userId?: number, weight?: number) => void;
    /** Бота прибрали з чату. */
    left: (chatId: string | number, chatType?: string) => void;
    /** API мережі в межах одного чату (те саме, що ctx.ubn у grammY). */
    chat: (chatId: string | number | undefined, chatType?: string | undefined) => UbnContextApi;
    visit: (chatId: string | number | undefined, chatType?: string, userId?: number) => UbnContextApi;
    /** Відправити накопичене зараз. */
    flush: () => Promise<void>;
    /** Зупинити таймери, відправити й зберегти все; викличте перед зупинкою бота. Повторний виклик нічого не робить. */
    stop(): Promise<void>;
    /** Забути всю статистику чатів, кеш і чергу (файл теж). */
    reset(): Promise<void>;
};
export type UbnNetwork = ReturnType<typeof createNetwork>;
