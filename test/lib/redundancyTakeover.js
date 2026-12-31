const assert = require('node:assert');
const { createAdapter } = require('./stubAdapter');

// The other host of a redundant pair becomes the master: the adapter runs against a real database, without js-controller.
// First an instance writes as the former master and is lost, then a second one continues with what was remembered.

const MINUTE = 60_000;
const delay = ms => new Promise(resolve => setTimeout(resolve, ms));

/** A change of a state. Without `lc` the value is a new one */
const change = (ts, val, lc = ts) => ({ val, ts, lc, ack: true, q: 0, from: 'system.adapter.javascript.0' });

function prepare(config, custom, states, type) {
    const adapter = createAdapter();
    adapter.host = 'test';
    adapter.config = { writeNulls: true, ...config };
    adapter.currentStates = states;
    Object.assign(adapter, {
        setState: async () => {},
        delay,
        getForeignObject: (id, cb) => setImmediate(() => cb(null, { _id: id, common: { type }, native: {} })),
        getForeignObjectAsync: async () => ({ common: { defaultHistory: 'sql.0' }, native: {} }),
        subscribeForeignObjectsAsync: async () => {},
        subscribeForeignStates: () => {},
        unsubscribeForeignStates: () => {},
        extendForeignObject: () => {},
        getObjectView: (_design, _search, _params, cb) =>
            setImmediate(() =>
                cb(null, {
                    rows: Object.entries(custom).map(([id, settings]) => ({
                        id,
                        value: { 'sql.0': { enabled: true, ...settings } },
                    })),
                }),
            ),
        getForeignState: (id, cb) => setImmediate(() => cb(null, structuredClone(states[id]))),
        getForeignStateAsync: async id => structuredClone(states[id]),
        sendTo: (_from, _command, message, callback) => callback(message),
    });
    return adapter;
}

async function waitFor(check, text) {
    for (let i = 0; i < 200; i++) {
        if (await check()) {
            return;
        }
        await delay(50);
    }
    assert.fail(`Timeout: ${text}`);
}

const isWritten = adapter =>
    !adapter.tasks.length &&
    !adapter.tasksReadType.length &&
    Object.values(adapter.sqlDPs).every(dp => !dp.isRunning?.length && !Object.keys(dp.inFlight || {}).length);

/** Read all values of a datapoint */
const read = (adapter, id) =>
    new Promise(resolve =>
        adapter.processMessage({
            command: 'getRawEntries',
            message: { id, sort: 'asc', limit: 5000 },
            from: 'test',
            callback: ({ result }) => resolve((result || []).map(({ ts, val }) => [ts, val])),
        }),
    );

/**
 * @param name name of the database
 * @param getConfig settings of the instance, null if the database cannot be used
 */
exports.register = (name, getConfig) => {
    describe(`Test redundancy: takeover with ${name}`, function () {
        this.timeout(60_000);
        let config;
        let now;
        let counter = 0;
        let id;
        let adapters;

        before(async function () {
            config = await getConfig();
            if (!config) {
                this.skip();
            }
        });

        beforeEach(function () {
            now = Date.now();
            id = `javascript.0.test${now}_${counter++}`;
            adapters = [];
        });

        afterEach(async function () {
            for (const adapter of adapters) {
                await new Promise(resolve => adapter.options.unload(resolve));
            }
        });

        /**
         * Write values as the former master
         *
         * @param states the changes
         * @param options how it ends
         * @param options.settings settings of the datapoint
         * @param options.isStopped the instance is stopped properly, otherwise the host fails
         */
        async function runMaster(states, { settings = {}, isStopped = false } = {}) {
            const adapter = prepare({ ...config, writeNulls: false }, { [id]: settings }, {}, typeof states[0].val);
            await adapter.options.ready();
            await waitFor(() => adapter.sqlConnected && adapter.sqlDPs[id]?.config, 'connection of the former master');
            states.forEach(state => adapter.options.stateChange(id, structuredClone(state)));
            await waitFor(() => isWritten(adapter), 'values of the former master');
            adapter.config.writeNulls = isStopped && config.dbtype !== 'sqlite';
            if (!isStopped) {
                adapter.sqlDPs[id].list = [];
                adapter.sqlDPs[id].skipped = null;
            }
            await new Promise(resolve => adapter.options.unload(resolve));
        }

        /**
         * Continue on the other host
         *
         * @param remembered what js-controller has remembered there
         * @param options what is different
         * @param options.settings settings of the datapoint
         * @param options.later changes that arrive while the remembered ones are being stored
         * @param options.extra settings of the instance
         */
        async function takeOver(remembered, { settings = {}, later = [], extra = {} } = {}) {
            const current = [...remembered.states, ...later].at(-1) ?? change(now - 30 * MINUTE, 100);
            const adapter = prepare({ ...config, ...extra }, { [id]: settings }, { [id]: current }, typeof current.val);
            adapters.push(adapter);
            adapter.redundancy = {
                role: 'slave',
                sharedAddress: '192.0.2.1',
                receiveCommands: () => {},
                rememberChanges: async () => {},
                whenActive: async () => {
                    adapter.redundancy.role = 'master';
                },
                takeChanges: () => {
                    later.forEach(state => setImmediate(() => adapter.options.stateChange(id, structuredClone(state))));
                    return { [id]: structuredClone(remembered) };
                },
            };
            await adapter.options.ready();
            await waitFor(() => adapter.logs.some(line => line.includes('Continued 1 datapoints')), 'takeover');
            await waitFor(() => isWritten(adapter), 'values of the new master');
            assert.deepStrictEqual(
                adapter.logs.filter(line => line.startsWith('error') || line.startsWith('warn')),
                [],
            );
            return adapter;
        }

        const list = (count, step = 1_000) =>
            Array.from({ length: count }, (_, i) => change(now - (count - i) * step, i + 1));
        const pairs = states => states.map(({ ts, val }) => [ts, val]);

        it('adds the values that were only in the memory of the former master', async function () {
            const states = list(20);
            const settings = { maxLength: 7 };
            await runMaster(states.slice(0, 18), { settings });
            const later = [change(now + 10, 21), change(now + 20, 22)];
            const adapter = await takeOver({ since: now - 20 * MINUTE, states }, { settings, later });
            adapter.storeCached(id);
            await waitFor(async () => (await read(adapter, id)).length >= 22, 'all values');
            assert.deepStrictEqual(await read(adapter, id), pairs([...states, ...later]));
        });

        it('stores nothing twice', async function () {
            const states = list(10);
            await runMaster(states);
            const adapter = await takeOver({ since: now - 20 * MINUTE, states });
            assert.deepStrictEqual(await read(adapter, id), pairs(states));
        });

        it('stores texts and logical values', async function () {
            for (const values of [
                ['a', 'b', 'c'],
                [true, false, true],
            ]) {
                id = `javascript.0.test${now}_${counter++}`;
                const states = values.map((val, i) => change(now - 3_000 + i * 1_000, val));
                await runMaster(states.slice(0, 1));
                const adapter = await takeOver({ since: now - 20 * MINUTE, states });
                // MySQL and SQLite have no logical type
                const stored = (await read(adapter, id)).map(([ts, val]) => [
                    ts,
                    typeof values[0] === 'boolean' ? !!val : val,
                ]);
                assert.deepStrictEqual(stored, pairs(states));
            }
        });

        it('knows the last value if only changes are stored', async function () {
            const settings = { changesOnly: true, disableSkippedValueLogging: true };
            const states = [
                change(now - 5_000, 1),
                change(now - 4_000, 2),
                change(now - 3_000, 2, now - 4_000),
                change(now - 2_000, 3),
                change(now - 1_000, 3, now - 2_000),
            ];
            await runMaster(states.slice(0, 2), { settings });
            const adapter = await takeOver({ since: now - 20 * MINUTE, states }, { settings });
            assert.deepStrictEqual(await read(adapter, id), [
                [now - 5_000, 1],
                [now - 4_000, 2],
                [now - 2_000, 3],
            ]);
        });

        it('has a gap if this host has not remembered long enough', async function () {
            const since = now - 5_000;
            const states = [change(now - 4_000, 2), change(now - 1_000, 3)];
            await runMaster([change(now - MINUTE, 1)]);
            const adapter = await takeOver({ since, states });
            assert.deepStrictEqual(
                await read(adapter, id),
                config.dbtype === 'sqlite'
                    ? [[now - MINUTE, 1], ...pairs(states)]
                    : [[now - MINUTE, 1], [since, null], ...pairs(states)],
            );
        });

        it('goes on after the end of the former master', async function () {
            const states = [change(now - 2_000, 1), change(now - 1_000, 2)];
            await runMaster(states, { isStopped: true });
            const adapter = await takeOver({ since: now - 20 * MINUTE, states });
            const values = await read(adapter, id);
            if (config.dbtype === 'sqlite') {
                // no nulls are written into SQLite
                return assert.deepStrictEqual(values, pairs(states));
            }
            assert.deepStrictEqual(values.slice(0, 2), pairs(states));
            assert.deepStrictEqual(
                values.slice(2).map(([, val]) => val),
                [null, 2],
            );
            assert.ok(values[3][0] >= values[2][0], 'the value comes after the end');
        });
    });
};
