"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.SqlRecordStore = void 0;
exports.getChange = getChange;
const messages_1 = require("./messages");
/** The tables per type */
const TABLES = { 0: 'ts_number', 1: 'ts_string', 2: 'ts_bool' };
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
/**
 * Get what the other host has to do if this one gets a message that changes values
 *
 * @param command the command
 * @param message its data. A value to store that has no time gets the current one, so it is the same on both hosts
 * @param now the current time
 * @returns the change, or null if the other host does not need it
 */
function getChange(command, message, now = Date.now()) {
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
class SqlRecordStore {
    #host;
    /** Numbers and types of the datapoints of this host */
    #datapoints = new Map();
    /**
     * @param host the adapter
     */
    constructor(host) {
        this.#host = host;
    }
    /** Get all datapoints of the database */
    async getSeries() {
        const { getStatements, getDbName, execute } = this.#host;
        const { getIdSelect, getFirstTs } = getStatements();
        const rows = await execute(getIdSelect(getDbName()));
        const counters = await execute(getFirstTs(getDbName(), 'ts_counter'));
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
    async read(id, start, end, limit) {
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
    async write(series, values) {
        const { getDatapoint, getSource, insert, ignoresDuplicates } = this.#host;
        const { id, name, type } = series;
        const datapoint = await getDatapoint(name, type);
        const table = id === name ? TABLES[datapoint.type] : 'ts_counter';
        // MySQL has no key for the counters
        const known = ignoresDuplicates() && table !== 'ts_counter'
            ? null
            : await this.#readTimes(table, datapoint.index, values[0].ts, values.at(-1).ts);
        const sources = new Map();
        const rows = [];
        for (const value of values) {
            const val = (0, messages_1.valueForTable)(table, value.val);
            // both hosts can have another type for the same datapoint
            if (known?.has(value.ts) || val instanceof Error) {
                continue;
            }
            const from = value.from ?? '';
            if (!sources.has(from)) {
                sources.set(from, from ? await getSource(from) : 0);
            }
            const state = { val, ts: value.ts, ack: !!value.ack, q: value.q ?? 0 };
            rows.push({ state, from: sources.get(from), table });
        }
        if (rows.length) {
            await insert(name, rows);
        }
    }
    /** Until when everything is in the database */
    getStoredUntil() {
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
    async beforeFill(series, start, end) {
        const { getDatapoint, getStatements, getDbName, execute, flush } = this.#host;
        const { id, name, type } = series;
        if (id !== name) {
            return;
        }
        const datapoint = await getDatapoint(name, type);
        await flush(name);
        const last = end + MARKER_DELAY;
        await execute(getStatements().deleteMarkers(getDbName(), TABLES[datapoint.type], datapoint.index, MARKER_QUALITY, start, last));
    }
    /** A new database gets everything from the other host, also on the master */
    isNew() {
        return this.#host.isNew();
    }
    /**
     * Do what the other host was told with a message
     *
     * @param change the message
     */
    applyChange(change) {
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
    async #readRows(table, index, start, end, limit) {
        const { getStatements, getDbName, execute } = this.#host;
        const { getRawEntries, getCounterRows } = getStatements();
        const options = { start, end, limit, offset: 0, sort: 'asc' };
        const rows = await execute(table === 'ts_counter'
            ? getCounterRows(getDbName(), index, start, end, limit)
            : getRawEntries(getDbName(), table, index, options));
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
    async #readTimes(table, index, start, end) {
        const times = new Set();
        for (let from = start;;) {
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
exports.SqlRecordStore = SqlRecordStore;
//# sourceMappingURL=recordStore.js.map