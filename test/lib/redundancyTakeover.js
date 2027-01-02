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
        sendTo: (_from, _command, message, callback) => callback?.(message),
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
         * @param options.isSlow the database needs some time for the lookup of the source of a value
         */
        async function takeOver(remembered, { settings = {}, later = [], extra = {}, isSlow = false } = {}) {
            const current = [...remembered.states, ...later].at(-1) ?? change(now - 30 * MINUTE, 100);
            const adapter = prepare({ ...config, ...extra }, { [id]: settings }, { [id]: current }, typeof current.val);
            adapters.push(adapter);
            if (isSlow) {
                const getFrom = adapter.getFrom.bind(adapter);
                adapter.getFrom = (from, cb) => setTimeout(() => getFrom(from, cb), 300);
            }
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

        it('does not keep the values of the former master in the memory', async function () {
            // less than `maxLength`, so only the end of the takeover writes them
            const states = list(5);
            await runMaster(states.slice(0, 1), { settings: { maxLength: 0 } });
            const remembered = { since: now - 20 * MINUTE, states };
            const adapter = await takeOver(remembered, { settings: { maxLength: 100 }, isSlow: true });
            assert.strictEqual(adapter.sqlDPs[id].list.length, 0);
            assert.deepStrictEqual(await read(adapter, id), pairs(states));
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

    describe(`Test redundancy: a database on each host with ${name}`, function () {
        this.timeout(120_000);
        let config;
        let a;
        let b;
        let id;
        let now;
        const started = [];
        let counter = 0;

        before(async function () {
            config = await getConfig();
            if (!config) {
                this.skip();
            }
        });

        beforeEach(async function () {
            now = Date.now();
            id = `javascript.0.sync${now}_${counter++}`;
        });

        afterEach(async function () {
            for (const adapter of started.splice(0)) {
                await stop(adapter);
            }
        });

        const stop = adapter => new Promise(resolve => adapter.options.unload(resolve));

        /**
         * Start the instance on one of the hosts
         *
         * @param host name of the host, it is part of the name of its database
         * @param settings settings of the datapoint
         * @param state the current state
         */
        async function start(host, settings = {}, state = change(now - 1, 1)) {
            const own = config.fileName
                ? { fileName: config.fileName.replace('.db', `_${host}.db`) }
                : { dbname: `${config.dbname}_${host}` };
            const adapter = prepare({ ...config, ...own }, { [id]: settings }, { [id]: state }, typeof state.val);
            started.push(adapter);
            adapter.changes = [];
            adapter.steps = [];
            adapter.redundancy = {
                role: host === 'a' ? 'master' : 'slave',
                sharedAddress: '192.0.2.1',
                receiveCommands: () => adapter.steps.push('receiveCommands'),
                rememberChanges: async () => adapter.steps.push('rememberChanges'),
                whenActive: async () => adapter.steps.push('whenActive'),
                takeChanges: () => ({}),
                isHostSpecific: setting => setting === 'dbname',
                syncRecords: store => (adapter.store = store),
                changeRecords: item => adapter.changes.push(JSON.parse(JSON.stringify(item))),
            };
            await adapter.options.ready();
            await waitFor(() => adapter.store, 'connection');
            await waitFor(() => isWritten(adapter), 'values of the start');
            assert.deepStrictEqual(adapter.steps, host === 'a' ? ['whenActive'] : ['receiveCommands']);
            return adapter;
        }

        /** Do what js-controller does with everything one host is missing */
        async function sync(from, to, start = 0, end = Date.now(), limit = 3) {
            const json = value => JSON.parse(JSON.stringify(value));
            for (const series of json(await from.store.getSeries()).filter(item => item.name === id)) {
                let first = start;
                for (let isFirst = true; ; isFirst = false) {
                    const values = json(await from.store.read(series.id, first, end, limit));
                    if (values.length) {
                        isFirst && (await to.store.beforeFill(series, start, end));
                        await to.store.write(series, values);
                    }
                    if (values.length < limit) {
                        break;
                    }
                    first = values.at(-1).ts > first ? values.at(-1).ts : first + 1;
                }
            }
            await waitFor(() => isWritten(to), 'values of the other host');
        }

        const send = (adapter, states) =>
            states.forEach(state => adapter.options.stateChange(id, structuredClone(state)));
        const raw = (adapter, name = id) =>
            new Promise(resolve =>
                adapter.processMessage({
                    command: 'getRawEntries',
                    message: { id: name, sort: 'asc', limit: 5000 },
                    from: 'test',
                    callback: ({ result }) =>
                        resolve((result || []).map(row => ({ ...row, ack: !!row.ack, val: row.val }))),
                }),
            );
        const noErrors = adapter =>
            assert.deepStrictEqual(
                adapter.logs.filter(line => /^(error|warn)/.test(line)),
                [],
            );

        it('gives the other host everything, also what is only in the memory', async function () {
            const states = [1, 2, 3, 4, 5, 6, 7, 8].map(i => change(now - 60_000 + i * 1_000, i));
            a = await start('a', { maxLength: 5 });
            // the very first value of a datapoint is stored without its source, if that is a new one
            send(a, states.slice(0, 1));
            await waitFor(() => a.sqlDPs[id].index !== undefined, 'number of the datapoint');
            send(a, states.slice(1, 2));
            await waitFor(() => a.from[states[0].from], 'number of the source');
            send(a, states.slice(2));
            b = await start('b');
            await sync(a, b);
            const values = await raw(b);
            assert.deepStrictEqual(values, await raw(a));
            assert.deepStrictEqual(
                values.filter(({ val }) => val !== null).map(({ ts, val, ack }) => [ts, val, ack]),
                states.map(({ ts, val, ack }) => [ts, val, ack]),
            );
            assert.strictEqual(values.findLast(({ val }) => val === 8).from, states[0].from);
            // nothing changes if it is done again
            await sync(a, b);
            assert.deepStrictEqual(await raw(b), values);
            noErrors(a);
            noErrors(b);
            // only an empty database needs everything
            await stop(started.pop());
            b = await start('b');
            assert.strictEqual(b.store.isNew(), false);
        });

        it('fills the time a host was off, without its own end and start', async function () {
            const at = seconds => now + seconds * 1_000;
            a = await start('a');
            b = await start('b');
            send(a, [change(at(1), 1), change(at(2), 2)]);
            send(b, [change(at(1), 1), change(at(2), 2)]);
            await waitFor(() => isWritten(b), 'the first values');
            await stop(started.pop());
            const begin = await raw(a);
            send(a, [change(at(3), 3), change(at(4), 4)]);
            b = await start('b');
            send(a, [change(at(5), 5)]);
            send(b, [change(at(5), 5)]);
            await waitFor(() => isWritten(a) && isWritten(b), 'the last values');
            await sync(a, b, now - 1_000, at(4.5));
            const values = (await raw(b)).filter(({ ts }) => ts > now);
            assert.deepStrictEqual(
                values.filter(({ val }) => val !== null).map(({ val }) => val),
                [1, 2, 3, 4, 5],
            );
            const nulls = list => list.filter(({ val }) => val === null).length;
            assert.strictEqual(nulls(await raw(b)), nulls(begin), 'only the start of the other host is left');
            noErrors(b);
        });

        it('stores texts, logical values and counters', async function () {
            for (const [val, others] of [
                ['a', ["it's", '1.5', 'ü']],
                [true, [false, true]],
            ]) {
                id = `javascript.0.sync${now}_${counter++}`;
                const states = [val, ...others].map((item, i) => change(now - 10_000 + i * 1_000, item));
                a = await start('a', {}, states[0]);
                send(a, states);
                b = await start('b', {}, states[0]);
                await sync(a, b);
                assert.deepStrictEqual(await raw(b), await raw(a));
            }
            id = `javascript.0.sync${now}_${counter++}`;
            a = await start('a', { counter: true });
            send(a, [change(now - 5_000, 10), change(now - 4_000, 20), change(now - 3_000, 3), change(now - 2_000, 8)]);
            b = await start('b', { counter: true });
            await sync(a, b);
            const resets = async adapter => {
                const index = adapter.sqlDPs[id].index;
                const query = adapter.sqlFuncs.getCounterRows(adapter.config.dbname, index, 0, Date.now(), 100);
                const rows = await new Promise((resolve, reject) =>
                    adapter.borrowClientFromPool((_, client) =>
                        client.execute(query, (err, result) => {
                            adapter.returnClientToPool(client);
                            err ? reject(err) : resolve(result);
                        }),
                    ),
                );
                return rows.map(({ ts, val }) => [Number(ts), val]);
            };
            const expected = await resets(a);
            assert.ok(expected.length, 'the counter was reset');
            assert.deepStrictEqual(await resets(b), expected);
            await sync(a, b);
            assert.deepStrictEqual(await resets(b), expected);
        });

        it('does the changes of the messages on both hosts', async function () {
            a = await start('a');
            b = await start('b');
            const ts = now - 50_000;
            const tell = async (command, message) => {
                await new Promise(resolve => a.processMessage({ command, message, from: 'test', callback: resolve }));
                await waitFor(() => a.changes.length, command);
                for (const item of a.changes.splice(0)) {
                    await b.store.applyChange(item);
                }
                await delay(300);
                await waitFor(() => isWritten(b), command);
                const values = await raw(a);
                assert.deepStrictEqual(
                    (await raw(b)).filter(row => row.val !== null),
                    values.filter(row => row.val !== null),
                );
                return values.filter(row => row.val !== null).map(row => row.val);
            };
            const state = (offset, val) => ({ ts: ts + offset, val, ack: true, from: 'test', q: 0 });
            assert.deepStrictEqual(
                await tell('storeState', { id, state: [state(0, 1), state(1_000, 2), state(2_000, 3)] }),
                [1, 2, 3],
            );
            // without a time both hosts must use the same one
            assert.deepStrictEqual(await tell('storeState', { id, state: { val: 4 } }), [1, 2, 3, 4]);
            assert.deepStrictEqual(await tell('update', { id, state: { ts, val: 7 } }), [7, 2, 3, 4]);
            assert.deepStrictEqual(await tell('delete', { id, state: { ts } }), [2, 3, 4]);
            assert.deepStrictEqual(await tell('deleteRange', [{ id, start: ts, end: ts + 1_500 }]), [3, 4]);
            assert.deepStrictEqual(await tell('deleteAll', [{ id }]), []);
            assert.deepStrictEqual(b.changes, [], 'they do not come back');
            noErrors(b);
        });
    });
};
