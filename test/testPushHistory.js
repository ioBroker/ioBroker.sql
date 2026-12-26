const assert = require('node:assert');
const { createAdapter } = require('./lib/stubAdapter');

// The filters of pushHistory() with stubbed writes: which values reach the database (#587).

const ID = 'test.0.power';

function settings(extra) {
    return {
        debounceTime: 0,
        blockTime: 0,
        changesOnly: false,
        changesRelogInterval: 0,
        changesMinDelta: 0,
        ignoreZero: false,
        ignoreBelowNumber: null,
        ignoreAboveNumber: null,
        counter: false,
        storageType: false,
        disableSkippedValueLogging: false,
        enableDebugLogs: false,
        ...extra,
    };
}

function setup(config, type) {
    const adapter = createAdapter();
    const written = [];
    const markers = [];
    adapter.pushHelper = (id, state) => {
        written.push((state || adapter.sqlDPs[id].state).val);
    };
    adapter.pushValueIntoDB = (_id, state) => markers.push(state.val);
    adapter.sqlDPs = { [ID]: { config, type, realId: ID, list: [], inFlight: {} } };
    return { adapter, written, markers };
}

// close to now, because the relog stamps its value with Date.now()
const T0 = Date.now() - 10 * 60000;

function value(val, offset) {
    const ts = T0 + offset;
    return { val, ts, lc: ts, ack: true, q: 0, from: 'system.adapter.test.0' };
}

describe('Test pushHistory: changes only + relog + block time (#587)', function () {
    let adapter;
    afterEach(() => {
        const dp = adapter?.sqlDPs[ID];
        dp?.relogTimeout && clearTimeout(dp.relogTimeout);
    });

    it('a change back to the old value after the relog of a blocked value is written', function () {
        let written;
        ({ adapter, written } = setup(settings({ changesOnly: true, changesRelogInterval: 60, blockTime: 10000 })));

        adapter.pushHistory(ID, value(500, 1000));
        // within the block time: dropped, kept for the relog (#273)
        adapter.pushHistory(ID, value(0, 2000));
        assert.deepStrictEqual(written, [500]);

        // the relog interval is over: the blocked 0 W is written
        adapter.reLogHelper(ID);
        assert.deepStrictEqual(written, [500, 0]);

        // the value goes back to 500 W: a change against what the database shows now
        adapter.pushHistory(ID, value(500, 10 * 60000 + 10000));
        assert.deepStrictEqual(written, [500, 0, 500]);
    });

    it('without a blocked value the relog repeats the last value and changes only still skips equal values', function () {
        let written;
        ({ adapter, written } = setup(settings({ changesOnly: true, changesRelogInterval: 60 })));

        adapter.pushHistory(ID, value(500, 1000));
        adapter.reLogHelper(ID);
        assert.deepStrictEqual(written, [500, 500]);
        // 10 s after the relog: same value, within the relog interval
        adapter.pushHistory(ID, value(500, 10 * 60000 + 10000));
        assert.deepStrictEqual(written, [500, 500]);
        // a change: the skipped 500 goes in first, so charts show the step at the right time
        adapter.pushHistory(ID, value(0, 10 * 60000 + 20000));
        assert.deepStrictEqual(written, [500, 500, 500, 0]);
    });
});

describe('Test pushHistory: texts', function () {
    /** The values that reach the write queue; `dp` is what is known about the datapoint */
    function stored(dp, values) {
        const adapter = createAdapter();
        const result = [];
        adapter.pushValueIntoDB = (_id, state) => result.push(state.val);
        adapter.sqlDPs = { [ID]: { config: settings(), realId: ID, list: [], inFlight: {}, ...dp } };
        values.forEach((val, i) => adapter.pushHistory(ID, value(val, i * 1000)));
        return result;
    }

    it('the first value after a start is stored as it is when the database knows the datapoint as text', function () {
        // the type is only set with the first value, dbType is read at the start
        assert.deepStrictEqual(stored({ dbType: 1 }, ['1.10']), ['1.10']);
        assert.deepStrictEqual(stored({ dbType: 1 }, ['007', '', ' ', 'true']), ['007', '', ' ', 'true']);
    });

    it('numbers and booleans are read from a text as before', function () {
        assert.deepStrictEqual(stored({ dbType: 0 }, ['1.10', '7', '']), [1.1, 7, NaN]);
        assert.deepStrictEqual(stored({ dbType: 2 }, ['1', 'true', 'false']), [1, true, false]);
        const number = { dbType: 0, type: 0, config: settings({ storageType: 'Number' }) };
        // "abc" is no number and not stored, NaN becomes NULL
        assert.deepStrictEqual(stored(number, ['1.10', '', 'abc']), [1.1, NaN]);
        const boolean = { dbType: 2, type: 2, config: settings({ storageType: 'Boolean' }) };
        assert.deepStrictEqual(stored(boolean, ['1', '0', '', ' ', 'true', 'false']), [
            true,
            false,
            false,
            false,
            true,
            false,
        ]);
    });

    /** A datapoint whose type nobody knows yet; only the write itself is stubbed */
    function unknown(objectType, config = settings()) {
        const adapter = createAdapter();
        const written = [];
        adapter.pushValueIntoDB = (_id, state, _counter, _cacheOnly, cb) => {
            written.push(state.val);
            cb?.();
        };
        adapter.getForeignObject = (_id, cb) => setImmediate(() => cb(null, { common: { type: objectType } }));
        adapter.sqlDPs = { [ID]: { config, realId: ID, list: [], inFlight: {} } };
        return { adapter, written };
    }
    const settled = () => new Promise(resolve => setTimeout(resolve, 30));

    it('the first values of a new text datapoint are stored as they are, in their order', async function () {
        const { adapter, written } = unknown('string');
        ['1.10', '007', 'true', '', 'abc'].forEach((val, i) => adapter.pushHistory(ID, value(val, i * 1000)));
        await settled();
        assert.deepStrictEqual(written, ['1.10', '007', 'true', '', 'abc']);
    });

    it('the first value after changed settings is stored as it is', async function () {
        const { adapter, written } = unknown('string');
        adapter.config = { changesRelogInterval: 0, changesMinDelta: 0, blockTime: 0, debounceTime: 0, retention: 0 };
        adapter.pushHistory(ID, value('abc', 0));
        await settled();
        adapter.reInit(ID, ID, ID, {
            common: { name: 'Text', type: 'string', custom: { 'sql.0': { enabled: true, blockTime: 5 } } },
        });
        adapter.pushHistory(ID, value('1.10', 1000));
        await settled();
        assert.deepStrictEqual(written, ['abc', '1.10']);
    });

    it('the first value of a new number datapoint is still converted', async function () {
        const { adapter, written } = unknown('number');
        adapter.pushHistory(ID, value('1.10', 0));
        await settled();
        assert.deepStrictEqual(written, [1.1]);
    });

    it('"changes only" compares the first values of a new datapoint too', async function () {
        const { adapter, written } = unknown('string', settings({ changesOnly: true }));
        ['1.10', '1.10', '1.1'].forEach((val, i) => adapter.pushHistory(ID, value(val, i * 1000)));
        await settled();
        // the repeated value is written again as the last one before the change, see "skipped"
        assert.deepStrictEqual(written, ['1.10', '1.10', '1.1']);
    });

    it('storeState into a new datapoint waits for the type and answers once', async function () {
        const { adapter, written } = unknown('string');
        const answers = [];
        adapter.pushHelper(ID, value('1.10', 0), err => answers.push(err));
        assert.deepStrictEqual(answers, []);
        await settled();
        assert.deepStrictEqual(written, ['1.10']);
        assert.deepStrictEqual(answers, [undefined]);
    });

    it('storeState reports a datapoint that was disabled while its type was read', async function () {
        const { adapter, written } = unknown('string');
        const answers = [];
        adapter.pushHelper(ID, value('1.10', 0), err => answers.push(String(err)));
        delete adapter.sqlDPs[ID];
        await settled();
        assert.deepStrictEqual(written, []);
        assert.strictEqual(answers.length, 1);
        assert.match(answers[0], /not enabled anymore/);
    });

    it('storeState into a datapoint without settings uses the stored type', function () {
        const adapter = createAdapter();
        let pushed;
        adapter.pushValueIntoDB = (_id, state) => (pushed = state.val);
        adapter.sqlDPs = { [ID]: { realId: ID, type: 1, dbType: 1 } };
        adapter.pushHelper(ID, value('1.10', 0));
        assert.strictEqual(pushed, '1.10');
    });
});

describe('Test a change of the object', function () {
    const object = (custom, name = 'Power') => ({
        common: { name, type: 'number', custom: { 'sql.0': { enabled: true, changesOnly: true, ...custom } } },
    });

    function setup(custom) {
        const adapter = createAdapter();
        adapter.config = { changesRelogInterval: 0, changesMinDelta: 0, blockTime: 0, debounceTime: 0, retention: 0 };
        adapter.reInit(ID, ID, ID, object(custom));
        const dp = adapter.sqlDPs[ID];
        dp.lastLogTime = T0;
        // the first value starts the detection of the type
        adapter.getForeignObject = (_id, cb) => cb(null, object());
        adapter.tasksReadType.push({ id: ID, state: value(1, 0) });
        adapter.processReadTypes();
        return { adapter, dp };
    }

    it('keeps the datapoint as it is when its settings are the same', function () {
        const { adapter, dp } = setup({});
        assert.strictEqual(dp.config.storageType, 'Number', 'precondition: the type was detected');
        adapter.reInit(ID, ID, ID, object({}, 'Power of the oven'));
        assert.strictEqual(adapter.sqlDPs[ID], dp);
        assert.strictEqual(dp.lastLogTime, T0);
    });

    it('takes changed settings, also of the storage type', function () {
        for (const change of [{ blockTime: 5 }, { storageType: 'String' }, { changesOnly: false }]) {
            const { adapter, dp } = setup({});
            adapter.reInit(ID, ID, ID, object(change));
            assert.notStrictEqual(adapter.sqlDPs[ID], dp, JSON.stringify(change));
        }
        // back from a chosen storage type to "automatic"
        const { adapter, dp } = setup({ storageType: 'Number' });
        adapter.reInit(ID, ID, ID, object({}));
        assert.notStrictEqual(adapter.sqlDPs[ID], dp);
        assert.strictEqual(adapter.sqlDPs[ID].config.storageType, false);
    });
});

describe('Test a datapoint that is disabled while the adapter still works on it', function () {
    function setup(dp) {
        const adapter = createAdapter();
        adapter.sqlDPs = { [ID]: { config: settings(), realId: ID, list: [], inFlight: {}, ...dp } };
        adapter.sqlFuncs = { getIdUpdate: () => 'UPDATE' };
        return adapter;
    }
    /** Look up the type for one value; the answer of the lookup */
    const lookup = adapter =>
        new Promise(resolve => {
            adapter.tasksReadType.push({ id: ID, state: value(1, 0), cb: resolve });
            adapter.processReadTypes();
        });

    it('while its type is read from the object', async function () {
        const adapter = setup();
        adapter.getForeignObject = (_id, cb) => {
            delete adapter.sqlDPs[ID];
            cb(null, { common: { type: 'number' } });
        };
        assert.match(String(await lookup(adapter)), /not enabled anymore/);
        await new Promise(resolve => setImmediate(resolve));
        assert.strictEqual(adapter.tasksReadType.length, 0, 'the next lookup can start');
    });

    it('while its type is written to the database', async function () {
        const adapter = setup({ index: 1, dbType: 0, config: settings({ storageType: 'String' }) });
        adapter.returnClientToPool = () => {};
        adapter.borrowClientFromPool = cb =>
            cb(null, {
                execute: (_query, done) => {
                    delete adapter.sqlDPs[ID];
                    done(null);
                },
            });
        assert.match(String(await lookup(adapter)), /not enabled anymore/);
    });

    it('new settings while its type is read are not overwritten with the detected type', async function () {
        const adapter = setup();
        adapter.getForeignObject = (_id, cb) => {
            adapter.sqlDPs[ID] = { ...adapter.sqlDPs[ID], config: settings({ storageType: 'String' }) };
            cb(null, { common: { type: 'number' } });
        };
        assert.strictEqual(await lookup(adapter), undefined);
        assert.strictEqual(adapter.sqlDPs[ID].config.storageType, 'String');
        assert.strictEqual(adapter.sqlDPs[ID].type, 1);
    });

    it('while its start value waits', async function () {
        const adapter = setup();
        const pushed = [];
        adapter.pushHistory = id => pushed.push(id);
        adapter.tasksStart.push({ id: 'test.0.gone', now: T0 }, { id: ID, now: T0 });
        adapter.processStartValues();
        await new Promise(resolve => setTimeout(resolve, 20));
        assert.deepStrictEqual(pushed, [ID]);
    });

    it('while the value for the relog is read', function () {
        const adapter = setup();
        adapter.getForeignState = (_id, cb) => {
            delete adapter.sqlDPs[ID];
            cb(null, value(1, 0));
        };
        adapter.reLogHelper(ID);
        assert.deepStrictEqual(adapter.sqlDPs, {});
    });
});

describe('Test pushHistory: counter while the type is still unknown (#587)', function () {
    it('a value before the type is known is no mismatch, the reset is still detected', function () {
        const { adapter, written, markers } = setup(settings({ counter: true }), undefined);

        adapter.pushHistory(ID, value(100, 1000));
        // meter replaced: lower value
        adapter.pushHistory(ID, value(5, 2000));

        assert.deepStrictEqual(written, [100, 5]);
        assert.deepStrictEqual(markers, [100, 5], 'both values go to ts_counter');
        assert.strictEqual(adapter.sqlDPs[ID].counterTypeReported, undefined);
        assert.deepStrictEqual(
            adapter.logs.filter(l => l.startsWith('error:')),
            [],
        );
    });

    it('a known type other than number is reported once', function () {
        const { adapter, markers } = setup(settings({ counter: true }), undefined);

        adapter.pushHistory(ID, value(100, 1000));
        // the type is resolved: the datapoint is stored as string
        adapter.sqlDPs[ID].type = 1;
        adapter.pushHistory(ID, value(5, 2000));
        adapter.pushHistory(ID, value(1, 3000));

        assert.deepStrictEqual(markers, []);
        const errors = adapter.logs.filter(l => l.startsWith('error:'));
        assert.strictEqual(errors.length, 1, errors.join(' | '));
        assert.match(errors[0], /"test\.0\.power" is stored as "String"/);
    });
});

// pushValueIntoDB(): values of one datapoint with the same timestamp. (id, ts) is the primary key and the
// INSERT ignores a conflict (#304), so a value whose timestamp is not moved is silently dropped.
const TS0 = 1_700_000_000_000;

function setupWrite() {
    const adapter = createAdapter();
    adapter.config = { maxLength: 1000 };
    adapter.from = {};
    // the type and the index are known: continue synchronously
    adapter.prepareTaskCheckTypeAndDbId = (_id, _state, _isCounter, cb) => cb();
    adapter.storeCached = () => {};
    adapter.sqlDPs = { [ID]: { config: {}, type: 0, index: 1, realId: ID, list: [], inFlight: {} } };
    return adapter;
}

function push(adapter, ts, val, isCounter = false) {
    adapter.pushValueIntoDB(ID, { val, ts, ack: true, q: 0 }, isCounter, true);
}

function stored(adapter) {
    return adapter.sqlDPs[ID].list.map(row => [row.state.ts - TS0, row.state.val]);
}

function assertUniqueTs(adapter) {
    const ts = adapter.sqlDPs[ID].list.filter(row => row.table !== 'ts_counter').map(row => row.state.ts);
    assert.strictEqual(new Set(ts).size, ts.length, `duplicate timestamps: ${ts.map(t => t - TS0)}`);
}

describe('Test pushValueIntoDB: values within the same millisecond', function () {
    it('two values in the same millisecond: the second one is moved by 1 ms', function () {
        const adapter = setupWrite();
        push(adapter, TS0, 1);
        push(adapter, TS0, 2);
        assert.deepStrictEqual(stored(adapter), [
            [0, 1],
            [1, 2],
        ]);
    });

    it('three and more values in the same millisecond: every value gets its own timestamp', function () {
        const adapter = setupWrite();
        for (let v = 1; v <= 5; v++) {
            push(adapter, TS0, v);
        }
        // on master: 0, 1, 0, 1, 0 - three of the five values collide and are dropped by the database
        assert.deepStrictEqual(stored(adapter), [
            [0, 1],
            [1, 2],
            [2, 3],
            [3, 4],
            [4, 5],
        ]);
    });

    it('a value that lands on a moved timestamp is moved behind it', function () {
        const adapter = setupWrite();
        push(adapter, TS0, 1);
        push(adapter, TS0, 2); // → +1
        push(adapter, TS0 + 1, 3); // its own ms is taken by value 2
        push(adapter, TS0 + 5, 4);
        assert.deepStrictEqual(stored(adapter), [
            [0, 1],
            [1, 2],
            [2, 3],
            [5, 4],
        ]);
    });

    it('a late value older than the current run keeps its timestamp', function () {
        const adapter = setupWrite();
        push(adapter, TS0 + 100, 1);
        push(adapter, TS0 + 100, 2); // → +101
        push(adapter, TS0 + 40, 3); // late: older than the run, stays at +40
        push(adapter, TS0 + 100, 4); // still the run of +100 → +102
        assert.deepStrictEqual(stored(adapter), [
            [100, 1],
            [101, 2],
            [40, 3],
            [102, 4],
        ]);
        assertUniqueTs(adapter);
    });

    it('counter markers keep their timestamp', function () {
        const adapter = setupWrite();
        push(adapter, TS0, 10, true);
        push(adapter, TS0, 0, true);
        assert.deepStrictEqual(stored(adapter), [
            [0, 10],
            [0, 0],
        ]);
    });

    it('late values with the same timestamp do not collide with each other', function () {
        const adapter = setupWrite();
        push(adapter, TS0 + 1000, 1);
        push(adapter, TS0 + 10, 2);
        push(adapter, TS0 + 10, 3);
        push(adapter, TS0 + 1000, 4);
        assert.deepStrictEqual(stored(adapter), [
            [1000, 1],
            [10, 2],
            [11, 3],
            [1001, 4],
        ]);
    });

    it('a value with a timestamp in the future does not switch the protection off', function () {
        const adapter = setupWrite();
        push(adapter, TS0 + 9_000_000, 1);
        push(adapter, TS0 + 10, 2);
        push(adapter, TS0 + 10, 3);
        push(adapter, TS0 + 20, 4);
        push(adapter, TS0 + 20, 5);
        assert.deepStrictEqual(stored(adapter), [
            [9_000_000, 1],
            [10, 2],
            [11, 3],
            [20, 4],
            [21, 5],
        ]);
    });

    it('a repeated import gets the same timestamps, so the database ignores it', function () {
        const adapter = setupWrite();
        for (let i = 0; i < 2; i++) {
            push(adapter, TS0 + 1, 1);
            push(adapter, TS0 + 2, 2);
            push(adapter, TS0 + 3, 3);
        }
        assert.deepStrictEqual(
            stored(adapter).map(([ts]) => ts),
            [1, 2, 3, 1, 2, 3],
        );
    });

    it('a value moved behind one run skips the run that follows', function () {
        const adapter = setupWrite();
        push(adapter, TS0 + 1, 1);
        push(adapter, TS0, 2);
        push(adapter, TS0, 3);
        assert.deepStrictEqual(stored(adapter), [
            [1, 1],
            [0, 2],
            [2, 3],
        ]);
    });

    // a reset writes two markers before the value itself
    function setupCounter() {
        const adapter = setupWrite();
        adapter.sqlDPs[ID].config = settings({ counter: true });
        return adapter;
    }

    function values(adapter) {
        return adapter.sqlDPs[ID].list
            .filter(row => row.table !== 'ts_counter')
            .map(row => [row.state.ts - TS0, row.state.val]);
    }

    function log(adapter, ts, val) {
        adapter.pushHistory(ID, { val, ts, lc: ts, ack: true, q: 0, from: 'system.adapter.test.0' });
    }

    it('counter: a reset within a run does not make its values collide', function () {
        const adapter = setupCounter();
        for (const val of [10, 11, 12, 1, 2]) {
            log(adapter, TS0, val);
        }
        assert.deepStrictEqual(values(adapter), [
            [0, 10],
            [1, 11],
            [2, 12],
            [3, 1],
            [4, 2],
        ]);
        assertUniqueTs(adapter);
    });

    it('counter: a late value after a reset keeps its timestamp', function () {
        const adapter = setupCounter();
        log(adapter, TS0, 10);
        log(adapter, TS0 + 1000, 1);
        push(adapter, TS0 + 500, 7);
        assert.deepStrictEqual(values(adapter), [
            [0, 10],
            [1000, 1],
            [500, 7],
        ]);
    });
});
