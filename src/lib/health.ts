/**
 * What sql reports to the system health of admin (message `getHealth`, `common.supportedMessages.health`): what only
 * the adapter knows. A finding is a condition, not an event: it is reported as long as it is true, and admin drops it
 * when it is no longer reported. That the database is not connected admin sees itself in `info.connection`.
 */

type Languages = 'en' | 'de' | 'ru' | 'pt' | 'nl' | 'fr' | 'it' | 'es' | 'pl' | 'uk' | 'zh-cn';
type Texts = Record<Languages, string>;

/** One finding, as admin wants it */
export interface HealthFinding {
    check: string;
    severity: 'error' | 'warning' | 'info';
    lens?: 'running' | 'config' | 'devices' | 'security' | 'recovery' | 'tidy';
    subject?: string;
    title: Texts;
    message: Texts;
    link?: string;
}

/** The refusals of the full task queue, see {@link noteQueueFull} */
export interface QueueFull {
    /** The first refusal of this episode, in ms */
    first: number;
    /** The last refusal, in ms */
    last: number;
    /** Refused requests since `first` */
    count: number;
}

/** What the adapter knows, see {@link healthFindings} */
export interface HealthInput {
    /** Values kept in memory for the next write, because the database did not take them; `null` if none */
    kept: {
        /** The kept values */
        count: number;
        /** The datapoints they belong to */
        datapoints: number;
        /** Since when values are kept, in ms */
        since: number;
        /** Values dropped since then, because too many were kept */
        dropped: number;
        /** Why the last write failed */
        error: string;
    } | null;
    /** The task queue (SQLite) refused requests */
    queueFull: QueueFull | null;
    /** The datapoints whose last write the database refused: the values are lost */
    writeFailed: { id: string; error: string; ts: number }[];
    /** The limit of the task queue */
    maxTasks: number;
}

/** A refusal of the full queue is reported for so long, and a refusal after a longer pause starts a new episode */
export const QUEUE_FULL_RECENT = 3_600_000;

/** Admin takes at most so many findings of an instance */
const MAX_FINDINGS = 20;

/** Errors of the database are cut to this length, admin takes at most 500 characters per message */
const MAX_ERROR = 200;

const LANGUAGES: Languages[] = ['en', 'de', 'ru', 'pt', 'nl', 'fr', 'it', 'es', 'pl', 'uk', 'zh-cn'];

const TEXTS: Record<string, Texts> = {
    valuesKeptTitle: {
        en: 'Values waiting for the database',
        de: 'Werte, die auf die Datenbank warten',
        ru: 'Значения, ожидающие записи в базу данных',
        pt: 'Valores à espera da base de dados',
        nl: 'Waarden die op de database wachten',
        fr: 'Valeurs en attente de la base de données',
        it: 'Valori in attesa del database',
        es: 'Valores a la espera de la base de datos',
        pl: 'Wartości czekające na bazę danych',
        uk: 'Значення, що чекають на запис у базу даних',
        'zh-cn': '等待写入数据库的值',
    },
    valuesKept: {
        en: 'Since {since}, {count} values of {datapoints} datapoints are kept in memory, because they could not be written: {error}. They are lost if the instance is stopped before they are written.',
        de: 'Seit {since} werden {count} Werte von {datapoints} Datenpunkten im Speicher gehalten, weil sie nicht geschrieben werden konnten: {error}. Sie gehen verloren, wenn die Instanz vorher gestoppt wird.',
        ru: 'С {since} в памяти хранятся значения, которые не удалось записать: {count} (точек данных: {datapoints}). Причина: {error}. Они будут потеряны, если экземпляр остановить раньше.',
        pt: 'Desde {since}, {count} valores de {datapoints} pontos de dados estão guardados na memória, porque não puderam ser escritos: {error}. Perdem-se se a instância for parada antes.',
        nl: 'Sinds {since} worden {count} waarden van {datapoints} datapunten in het geheugen bewaard, omdat ze niet geschreven konden worden: {error}. Ze gaan verloren als de instantie eerder wordt gestopt.',
        fr: "Depuis {since}, {count} valeurs de {datapoints} points de données sont gardées en mémoire, car elles n'ont pas pu être écrites : {error}. Elles seront perdues si l'instance est arrêtée avant.",
        it: "Dal {since}, {count} valori di {datapoints} punti dati sono tenuti in memoria, perché non è stato possibile scriverli: {error}. Andranno persi se l'istanza viene fermata prima.",
        es: 'Desde {since}, {count} valores de {datapoints} puntos de datos se guardan en memoria, porque no se pudieron escribir: {error}. Se perderán si la instancia se detiene antes.',
        pl: 'Od {since} w pamięci są przechowywane wartości, których nie udało się zapisać: {count} (punkty danych: {datapoints}). Przyczyna: {error}. Zostaną utracone, jeśli instancja zostanie wcześniej zatrzymana.',
        uk: 'З {since} у памʼяті зберігаються значення, які не вдалося записати: {count} (точок даних: {datapoints}). Причина: {error}. Їх буде втрачено, якщо екземпляр зупинити раніше.',
        'zh-cn':
            '自 {since} 起，{datapoints} 个数据点的 {count} 个值因无法写入而保存在内存中：{error}。如果实例在写入前被停止，这些值将丢失。',
    },
    valuesDropped: {
        en: ' {dropped} older values have already been dropped.',
        de: ' {dropped} ältere Werte wurden bereits verworfen.',
        ru: ' Уже отброшено более старых значений: {dropped}.',
        pt: ' {dropped} valores mais antigos já foram descartados.',
        nl: ' {dropped} oudere waarden zijn al verworpen.',
        fr: ' {dropped} valeurs plus anciennes ont déjà été abandonnées.',
        it: ' {dropped} valori più vecchi sono già stati scartati.',
        es: ' Ya se han descartado {dropped} valores más antiguos.',
        pl: ' Odrzucono już starsze wartości: {dropped}.',
        uk: ' Уже відкинуто старіших значень: {dropped}.',
        'zh-cn': '已丢弃 {dropped} 个较早的值。',
    },
    queueFullTitle: {
        en: 'Database requests that were refused',
        de: 'Abgelehnte Anfragen an die Datenbank',
        ru: 'Отклонённые запросы к базе данных',
        pt: 'Pedidos à base de dados recusados',
        nl: 'Geweigerde verzoeken aan de database',
        fr: 'Requêtes à la base de données refusées',
        it: 'Richieste al database rifiutate',
        es: 'Solicitudes a la base de datos rechazadas',
        pl: 'Odrzucone zapytania do bazy danych',
        uk: 'Відхилені запити до бази даних',
        'zh-cn': '被拒绝的数据库请求',
    },
    queueFull: {
        en: 'Since {first}, {count} requests to the database were refused (last: {last}), because more than {max} requests were waiting. The database cannot keep up, e.g. with the requests of charts or scripts.',
        de: 'Seit {first} wurden {count} Anfragen an die Datenbank abgelehnt (zuletzt: {last}), weil mehr als {max} Anfragen warteten. Die Datenbank kommt nicht hinterher, z. B. mit den Anfragen von Diagrammen oder Skripten.',
        ru: 'С {first} отклонено запросов к базе данных: {count} (последний: {last}), потому что в очереди было больше {max} запросов. База данных не успевает, например, за запросами графиков или скриптов.',
        pt: 'Desde {first}, {count} pedidos à base de dados foram recusados (último: {last}), porque mais de {max} pedidos estavam à espera. A base de dados não acompanha, p. ex., os pedidos de gráficos ou scripts.',
        nl: 'Sinds {first} zijn {count} verzoeken aan de database geweigerd (laatste: {last}), omdat er meer dan {max} verzoeken wachtten. De database kan het niet bijhouden, bijv. met de verzoeken van grafieken of scripts.',
        fr: 'Depuis {first}, {count} requêtes à la base de données ont été refusées (dernière : {last}), car plus de {max} requêtes étaient en attente. La base de données ne suit pas, p. ex. les requêtes des graphiques ou des scripts.',
        it: 'Dal {first} sono state rifiutate {count} richieste al database (ultima: {last}), perché più di {max} richieste erano in attesa. Il database non riesce a stare al passo, ad es. con le richieste di grafici o script.',
        es: 'Desde {first} se han rechazado {count} solicitudes a la base de datos (última: {last}), porque había más de {max} solicitudes en espera. La base de datos no da abasto, p. ej. con las solicitudes de gráficos o scripts.',
        pl: 'Od {first} odrzucono zapytania do bazy danych: {count} (ostatnie: {last}), ponieważ czekało ponad {max} zapytań. Baza danych nie nadąża, np. z zapytaniami wykresów lub skryptów.',
        uk: 'З {first} відхилено запитів до бази даних: {count} (останній: {last}), бо в черзі було понад {max} запитів. База даних не встигає, наприклад, за запитами графіків або скриптів.',
        'zh-cn':
            '自 {first} 起，已有 {count} 个数据库请求被拒绝（最近一次：{last}），因为等待中的请求超过 {max} 个。数据库处理不过来，例如图表或脚本的请求。',
    },
    writeFailedTitle: {
        en: 'Datapoints whose values are not stored',
        de: 'Datenpunkte, deren Werte nicht gespeichert werden',
        ru: 'Точки данных, значения которых не сохраняются',
        pt: 'Pontos de dados cujos valores não são guardados',
        nl: 'Datapunten waarvan de waarden niet worden opgeslagen',
        fr: 'Points de données dont les valeurs ne sont pas enregistrées',
        it: 'Punti dati i cui valori non vengono salvati',
        es: 'Puntos de datos cuyos valores no se guardan',
        pl: 'Punkty danych, których wartości nie są zapisywane',
        uk: 'Точки даних, значення яких не зберігаються',
        'zh-cn': '数值未被保存的数据点',
    },
    writeFailed: {
        en: 'The database refused the last values of {id}, they are lost: {error}',
        de: 'Die Datenbank hat die letzten Werte von {id} abgelehnt, sie sind verloren: {error}',
        ru: 'База данных отклонила последние значения {id}, они потеряны: {error}',
        pt: 'A base de dados recusou os últimos valores de {id}, perderam-se: {error}',
        nl: 'De database heeft de laatste waarden van {id} geweigerd, ze zijn verloren: {error}',
        fr: 'La base de données a refusé les dernières valeurs de {id}, elles sont perdues : {error}',
        it: 'Il database ha rifiutato gli ultimi valori di {id}, sono andati persi: {error}',
        es: 'La base de datos rechazó los últimos valores de {id}, se han perdido: {error}',
        pl: 'Baza danych odrzuciła ostatnie wartości {id}, zostały utracone: {error}',
        uk: 'База даних відхилила останні значення {id}, їх втрачено: {error}',
        'zh-cn': '数据库拒绝了 {id} 的最新值，这些值已丢失：{error}',
    },
};

/** The locale of a language of ioBroker */
function locale(lang: Languages): string {
    return lang === 'zh-cn' ? 'zh-CN' : lang;
}

/** A time in ms as date and time of the language, in the time zone of the system */
function formatTime(ts: number, lang: Languages): string {
    try {
        return new Date(ts).toLocaleString(locale(lang), { dateStyle: 'short', timeStyle: 'short' });
    } catch {
        return new Date(ts).toISOString();
    }
}

/** A count with the digit grouping of the language */
function formatCount(count: number, lang: Languages): string {
    try {
        return count.toLocaleString(locale(lang));
    } catch {
        return String(count);
    }
}

/** An error of the database as one short line */
function shortError(error: string): string {
    const text = (error || '').replace(/\s+/g, ' ').trim() || '?';
    return text.length > MAX_ERROR ? `${text.substring(0, MAX_ERROR - 1)}…` : text;
}

/**
 * A text in all languages with its placeholders filled in
 *
 * @param texts the text with placeholders like `{count}`
 * @param values the plain values (strings as they are, numbers with digit grouping)
 * @param times the times in ms, as date and time of each language
 */
function fill(texts: Texts, values: Record<string, string | number>, times: Record<string, number> = {}): Texts {
    const result = {} as Texts;
    for (const lang of LANGUAGES) {
        result[lang] = texts[lang].replace(/\{(\w+)\}/g, (match, name: string) => {
            if (times[name] !== undefined) {
                return formatTime(times[name], lang);
            }
            const value = values[name];
            if (value === undefined) {
                return match;
            }
            return typeof value === 'number' ? formatCount(value, lang) : value;
        });
    }
    return result;
}

/** Two texts after each other, in every language */
function join(first: Texts, second: Texts): Texts {
    const result = {} as Texts;
    for (const lang of LANGUAGES) {
        result[lang] = first[lang] + second[lang];
    }
    return result;
}

/**
 * Count a request that the full task queue refused
 *
 * @param record the refusals so far
 * @param now the current time, in ms
 * @returns the refusals with this one; a refusal long after the last one starts a new episode
 */
export function noteQueueFull(record: QueueFull | null, now: number = Date.now()): QueueFull {
    if (!record || now - record.last >= QUEUE_FULL_RECENT) {
        return { first: now, last: now, count: 1 };
    }
    return { first: record.first, last: now, count: record.count + 1 };
}

/** The settings of an object in admin */
function objectLink(id: string): string {
    return `#tab-objects/select/${encodeURIComponent(id)}`;
}

/**
 * The findings of the adapter now
 *
 * @param input what the adapter knows
 * @param now the current time, in ms
 */
export function healthFindings(input: HealthInput, now: number = Date.now()): HealthFinding[] {
    const findings: HealthFinding[] = [];
    const kept = input.kept;
    if (kept && (kept.count > 0 || kept.dropped > 0)) {
        let message = fill(
            TEXTS.valuesKept,
            { count: kept.count, datapoints: kept.datapoints, error: shortError(kept.error) },
            { since: kept.since },
        );
        if (kept.dropped > 0) {
            message = join(message, fill(TEXTS.valuesDropped, { dropped: kept.dropped }));
        }
        findings.push({
            check: 'valuesKept',
            severity: 'warning',
            lens: 'running',
            title: TEXTS.valuesKeptTitle,
            message,
        });
    }
    const queue = input.queueFull;
    if (queue && now - queue.last < QUEUE_FULL_RECENT) {
        findings.push({
            check: 'queueFull',
            severity: 'warning',
            lens: 'running',
            title: TEXTS.queueFullTitle,
            message: fill(
                TEXTS.queueFull,
                { count: queue.count, max: input.maxTasks },
                { first: queue.first, last: queue.last },
            ),
        });
    }
    // the newest first: admin takes only the first findings
    const failed = [...input.writeFailed].sort((a, b) => b.ts - a.ts);
    for (const { id, error } of failed) {
        if (findings.length >= MAX_FINDINGS) {
            break;
        }
        findings.push({
            check: 'writeFailed',
            severity: 'warning',
            lens: 'running',
            subject: id,
            title: TEXTS.writeFailedTitle,
            message: fill(TEXTS.writeFailed, { id, error: shortError(error) }),
            link: objectLink(id),
        });
    }
    return findings;
}
