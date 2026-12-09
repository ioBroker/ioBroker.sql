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
