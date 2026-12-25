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
