/**
 * In a redundant pair of js-controller with a database on each host, both instances record by themselves. js-controller
 * remembers when a host was off, and gets the values of this time from the instance on the other host. This is the access
 * to the values of this host for it.
 */
import type { RawEntriesOptions, SqlStatement, TableName } from '../types';
import { valueForTable } from './messages';
import type { RecordStore, RecordedSeries, RecordedValue } from './redundancy';

/** Type of the values of a datapoint: number, text or logical value */
type StorageType = 0 | 1 | 2;

/** The tables per type */
const TABLES: Record<StorageType, TableName> = { 0: 'ts_number', 1: 'ts_string', 2: 'ts_bool' };
/** Messages that change values. The instance on the slave does not get them */
const CHANGING_COMMANDS = ['update', 'delete', 'deleteAll', 'deleteRange', 'storeState', 'destroy'];
/** Prefix of the ID of the second series of a datapoint that counts something: when its counter was reset */
const COUNTER_PREFIX = 'counter:';
/** Quality of the `null` an instance writes at its start and its end */
const MARKER_QUALITY = 0x40;
/** An instance writes it some milliseconds after it has asked js-controller for the missing values */
const MARKER_DELAY = 10_000;
/** Number of own values that are read at once to compare them */
const COMPARE_LIMIT = 10_000;

/** A value in one of the tables */
export interface StoredRow extends RecordedValue {
    /** The value */
    val: unknown;
    /** Whether it was confirmed, not in the table for counters */
    ack?: unknown;
    /** Quality, not in the table for counters */
    q?: number | null;
    /** Name of the source */
    from?: string | null;
}

/** The part of the adapter that is needed here */
export interface RecordStoreHost {
    /** Name of the own instance as source */
    ownSource: string;
    /** Name of the database */
    getDbName: () => string;
    /** Whether the tables ignore a value that they have already. MSSQL has no such key */
    ignoresDuplicates: () => boolean;
    /** The statements of the dialect */
    getStatements: () => {
        getIdSelect: (dbName: string) => SqlStatement;
        getFirstTs: (dbName: string, table: TableName) => SqlStatement;
        getRawEntries: (dbName: string, table: TableName, index: number, options: RawEntriesOptions) => SqlStatement;
        getCounterRows: (dbName: string, index: number, start: number, end: number, limit: number) => SqlStatement;
        deleteMarkers: (
            dbName: string,
            table: TableName,
            index: number,
            quality: number,
            start: number,
            end: number,
        ) => SqlStatement;
    };
    /** Execute a statement */
    execute: <T>(statement: SqlStatement) => Promise<T[]>;
    /** Write everything a datapoint still has in the memory */
    flush: (name: string) => Promise<void>;
    /** Time of the oldest value that is not in the database yet, null if there is none */
    getOldestPending: () => number | null;
    /** Whether the database was empty at the start of the instance */
    isNew: () => boolean;
    /** Get number and type of a datapoint. It is created if it does not exist */
    getDatapoint: (name: string, type: StorageType) => Promise<{ index: number; type: StorageType }>;
    /** Get the number of a source. It is created if it does not exist */
    getSource: (name: string) => Promise<number>;
    /** Write rows */
    insert: (
        name: string,
        rows: { state: { val: any; ts: number; ack: boolean; q: number }; from: number; table: TableName }[],
    ) => Promise<void>;
    /** Do what a message says that the other instance has got */
    process: (change: { command: string; message: any }) => Promise<void>;
}

/**
 * Get what the other host has to do if this one gets a message that changes values
 *
 * @param command the command
 * @param message its data. A value to store that has no time gets the current one, so it is the same on both hosts
 * @param now the current time
 * @returns the change, or null if the other host does not need it
 */
export function getChange(command: string, message: any, now = Date.now()): { command: string; message: any } | null {
    if (!CHANGING_COMMANDS.includes(command)) {
        return null;
    }
    if (command === 'storeState' && message && typeof message === 'object') {
        const items = Array.isArray(message) ? message : [message];
        for (const state of items.flatMap(item => item?.state ?? [])) {
            if (state && typeof state === 'object') {
                state.ts ??= now;
            }
        }
    }
    return { command, message: structuredClone(message) };
}

/** The values of a database */
export class SqlRecordStore implements RecordStore {
    readonly #host: RecordStoreHost;
    /** Numbers and types of the datapoints of this host */
    readonly #datapoints = new Map<string, { index: number; type: StorageType }>();

    /**
     * @param host the adapter
     */
    constructor(host: RecordStoreHost) {
        this.#host = host;
    }

    /** Get all datapoints of the database */
    async getSeries(): Promise<RecordedSeries[]> {
        const { getStatements, getDbName, execute } = this.#host;
        const { getIdSelect, getFirstTs } = getStatements();
        const rows = await execute<{ id: number; type: StorageType; name: string }>(getIdSelect(getDbName()));
        const counters = await execute<{ id: number }>(getFirstTs(getDbName(), 'ts_counter'));
        const withCounter = new Set(counters.map(({ id }) => Number(id)));
        this.#datapoints.clear();
        return rows
            .filter(({ type }) => TABLES[type])
            .flatMap(({ id, type, name }) => {
                this.#datapoints.set(name, { index: id, type });
                return [
                    { id: name, name, type },
                    ...(withCounter.has(Number(id)) ? [{ id: `${COUNTER_PREFIX}${name}`, name, type }] : []),
                ];
            });
    }

    /**
     * Get values for the other host
     *
     * @param id ID of the series
     * @param start time of the first one
     * @param end time of the last one
     * @param limit number of values at most
     */
    async read(id: string, start: number, end: number, limit: number): Promise<RecordedValue[]> {
        const isCounter = id.startsWith(COUNTER_PREFIX);
        const datapoint = this.#datapoints.get(isCounter ? id.substring(COUNTER_PREFIX.length) : id);
        if (!datapoint) {
            // deleted meanwhile
            return [];
        }
        if (!isCounter) {
            await this.#host.flush(id);
        }
        const table = isCounter ? 'ts_counter' : TABLES[datapoint.type];
        const rows = await this.#readRows(table, datapoint.index, start, end, limit);
        return rows.map(({ ts, val, ack, q, from }) => ({
            ts,
            val,
            ...(!isCounter && { ack: !!ack, q: q ?? 0, from: from ?? '' }),
        }));
    }

    /**
     * Store values of the other host
     *
     * @param series the series
     * @param values its values
     */
    async write(series: RecordedSeries, values: RecordedValue[]): Promise<void> {
        const { getDatapoint, getSource, insert, ignoresDuplicates } = this.#host;
        const { id, name, type } = series as { id: string; name: string; type: StorageType };
        const datapoint = await getDatapoint(name, type);
        const table = id === name ? TABLES[datapoint.type] : 'ts_counter';
        // MySQL has no key for the counters
        const known =
            ignoresDuplicates() && table !== 'ts_counter'
                ? null
                : await this.#readTimes(table, datapoint.index, values[0].ts, values.at(-1)!.ts);
        const sources = new Map<string, number>();
        const rows: Parameters<typeof insert>[1] = [];
        for (const value of values as StoredRow[]) {
            const val = valueForTable(table, value.val);
            // both hosts can have another type for the same datapoint
            if (known?.has(value.ts) || val instanceof Error) {
                continue;
            }
            const from = value.from ?? '';
            if (!sources.has(from)) {
                sources.set(from, from ? await getSource(from) : 0);
            }
            const state = { val, ts: value.ts, ack: !!value.ack, q: value.q ?? 0 };
            rows.push({ state, from: sources.get(from)!, table });
        }
        if (rows.length) {
            await insert(name, rows);
        }
    }

    /** Until when everything is in the database */
    getStoredUntil(): number {
        const oldest = this.#host.getOldestPending();
        return oldest === null ? Date.now() : oldest - 1;
    }

    /**
     * Remove the `null` this instance has written at its end and its start. There are values for this time now
     *
     * @param series the series
     * @param start start of the time
     * @param end end of the time
     */
    async beforeFill(series: RecordedSeries, start: number, end: number): Promise<void> {
        const { getDatapoint, getStatements, getDbName, execute, flush } = this.#host;
        const { id, name, type } = series as { id: string; name: string; type: StorageType };
        if (id !== name) {
            return;
        }
        const datapoint = await getDatapoint(name, type);
        await flush(name);
        const last = end + MARKER_DELAY;
        await execute(
            getStatements().deleteMarkers(
                getDbName(),
                TABLES[datapoint.type],
                datapoint.index,
                MARKER_QUALITY,
                start,
                last,
            ),
        );
    }

    /** A new database gets everything from the other host, also on the master */
    isNew(): boolean {
        return this.#host.isNew();
    }

    /**
     * Do what the other host was told with a message
     *
     * @param change the message
     */
    applyChange(change: { command: string; message: any }): Promise<void> {
        return this.#host.process(change);
    }

    /**
     * Read rows in the order of their time
     *
     * @param table the table
     * @param index number of the datapoint
     * @param start time of the first one
     * @param end time of the last one
     * @param limit number of rows at most
     */
    async #readRows(table: TableName, index: number, start: number, end: number, limit: number): Promise<StoredRow[]> {
        const { getStatements, getDbName, execute } = this.#host;
        const { getRawEntries, getCounterRows } = getStatements();
        const options: RawEntriesOptions = { start, end, limit, offset: 0, sort: 'asc' };
        const rows = await execute<StoredRow>(
            table === 'ts_counter'
                ? getCounterRows(getDbName(), index, start, end, limit)
                : getRawEntries(getDbName(), table, index, options),
        );
        // PostgreSQL and MSSQL return a BIGINT as text
        return rows.map(row => ({ ...row, ts: Number(row.ts) }));
    }

    /**
     * Get the times of the values this host has already
     *
     * @param table the table
     * @param index number of the datapoint
     * @param start time of the first one
     * @param end time of the last one
     */
    async #readTimes(table: TableName, index: number, start: number, end: number): Promise<Set<number>> {
        const times = new Set<number>();
        for (let from = start; ;) {
            const rows = await this.#readRows(table, index, from, end, COMPARE_LIMIT);
            rows.forEach(({ ts }) => times.add(ts));
            const last = rows.at(-1)?.ts;
            if (rows.length < COMPARE_LIMIT || last === undefined) {
                return times;
            }
            from = last > from ? last : last + 1;
        }
    }
}
