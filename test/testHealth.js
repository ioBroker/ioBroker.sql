const assert = require('node:assert');

// Needs build/: the texts from the module of its own, what the adapter remembers from build/main.js with a stub
const { createAdapter } = require('./lib/stubAdapter');
const { healthFindings, noteQueueFull, QUEUE_FULL_RECENT } = require('../build/lib/health');

const MINUTE = 60_000;
const NOW = Date.UTC(2026, 11, 16, 12, 0, 0);
const ok = { kept: null, queueFull: null, writeFailed: [], maxTasks: 100 };

/** Every text in every language, without a placeholder left */
function assertTexts(findings) {
    for (const finding of findings) {
        for (const texts of [finding.title, finding.message]) {
            assert.strictEqual(Object.keys(texts).length, 11);
            assert.ok(
                Object.values(texts).every(text => text && !/\{\w+\}/.test(text)),
                JSON.stringify(texts),
            );
        }
    }
}

describe('Findings for the system health of admin', () => {
    it('reports nothing while all is well', () => {
        assert.deepStrictEqual(healthFindings(ok, NOW), []);
    });

    it('reports values kept in memory, with how many and since when', () => {
        const kept = {
            count: 1234,
            datapoints: 7,
            since: NOW - 30 * MINUTE,
            dropped: 0,
            error: 'connect ECONNREFUSED',
        };
        const [finding] = healthFindings({ ...ok, kept }, NOW);
        assert.strictEqual(finding.check, 'valuesKept');
        assert.strictEqual(finding.severity, 'warning');
        assert.strictEqual(finding.lens, 'running');
        const since = new Date(kept.since).toLocaleString('en', { dateStyle: 'short', timeStyle: 'short' });
        assert.ok(finding.message.en.startsWith(`Since ${since}, 1,234 values of 7 datapoints`), finding.message.en);
        assert.ok(finding.message.en.includes('connect ECONNREFUSED'));
        assert.ok(finding.message.de.includes('1.234 Werte von 7 Datenpunkten'), finding.message.de);
        assert.ok(!finding.message.en.includes('dropped'));
        assertTexts([finding]);

        const [dropped] = healthFindings({ ...ok, kept: { ...kept, dropped: 50 } }, NOW);
        assert.ok(dropped.message.en.endsWith(' 50 older values have already been dropped.'), dropped.message.en);
        assertTexts([dropped]);
    });

    it('cuts a long error', () => {
        const kept = { count: 1, datapoints: 1, since: NOW, dropped: 0, error: 'x'.repeat(1000) };
        const [finding] = healthFindings({ ...ok, kept }, NOW);
        assert.ok(finding.message.en.length < 500, String(finding.message.en.length));
    });

    it('reports a full queue for an hour after the last refusal', () => {
        let record = noteQueueFull(null, NOW - 20 * MINUTE);
        record = noteQueueFull(record, NOW - 10 * MINUTE);
        assert.deepStrictEqual(record, { first: NOW - 20 * MINUTE, last: NOW - 10 * MINUTE, count: 2 });
        const [finding] = healthFindings({ ...ok, queueFull: record }, NOW);
        assert.strictEqual(finding.check, 'queueFull');
        assert.ok(finding.message.en.includes('2 requests to the database were refused'), finding.message.en);
        assert.ok(finding.message.en.includes('more than 100 requests'), finding.message.en);
        assertTexts([finding]);

        assert.deepStrictEqual(healthFindings({ ...ok, queueFull: record }, record.last + QUEUE_FULL_RECENT), []);
        // a refusal after a long pause starts anew
        assert.deepStrictEqual(noteQueueFull(record, record.last + QUEUE_FULL_RECENT), {
            first: record.last + QUEUE_FULL_RECENT,
            last: record.last + QUEUE_FULL_RECENT,
            count: 1,
        });
    });

    it('reports every datapoint whose values the database refused, the newest first, at most 20 findings', () => {
        const writeFailed = [];
        for (let i = 0; i < 30; i++) {
            writeFailed.push({ id: `javascript.0.dp${i}`, error: `Data too long ${i}`, ts: NOW - (30 - i) * MINUTE });
        }
        const findings = healthFindings({ ...ok, writeFailed }, NOW);
        assert.strictEqual(findings.length, 20);
        assert.strictEqual(findings[0].check, 'writeFailed');
        assert.strictEqual(findings[0].subject, 'javascript.0.dp29');
        assert.strictEqual(findings[0].link, '#tab-objects/select/javascript.0.dp29');
        assert.ok(findings[0].message.en.includes('Data too long 29'));
        assert.strictEqual(new Set(findings.map(f => f.subject)).size, 20);
        assertTexts(findings);
    });

    it('puts the findings of the whole instance before the ones of the datapoints', () => {
        const findings = healthFindings(
            {
                ...ok,
                kept: { count: 1, datapoints: 1, since: NOW, dropped: 0, error: 'timeout' },
                queueFull: { first: NOW, last: NOW, count: 1 },
                writeFailed: [{ id: 'a.0.b', error: 'bad', ts: NOW }],
            },
            NOW,
        );
        assert.deepStrictEqual(
            findings.map(f => f.check),
            ['valuesKept', 'queueFull', 'writeFailed'],
        );
    });
});

describe('What the adapter remembers for getHealth', () => {
    const TS0 = 1_700_000_000_000;

    /** An adapter that writes every value at once; `answers` holds the callbacks of the writes that are running */
    function setup(...ids) {
        const adapter = createAdapter();
        adapter.config = { maxLength: 0, dbtype: 'mysql', writeNulls: false };
        adapter.from = {};
        adapter.prepareTaskCheckTypeAndDbId = (_id, _state, _isCounter, cb) => cb();
        const answers = [];
        adapter.pushValuesIntoDB = (_id, rows, cb) => answers.push(err => cb(err, isLost(err) ? rows : undefined));
        for (const id of ids) {
            adapter.sqlDPs[id] = { config: {}, type: 0, index: 1, list: [], inFlight: {} };
        }
        let ts = TS0;
        /** Start the write of one value */
        const write = id => adapter.pushValueIntoDB(id, { val: 1, ts: (ts += 1000), ack: true, q: 0 }, false);
        /** Write one value, and the database answers this write */
        const written = (id, err = null) => {
            write(id);
            answers.pop()(err);
        };
        const findings = () => {
            let result;
            adapter.sendTo = (_to, _command, answer) => (result = answer);
            adapter.processMessage({ command: 'getHealth', from: 'system.adapter.admin.0', callback: {}, message: {} });
            return result;
        };
        const checks = () => findings().map(f => (f.subject ? `${f.check} ${f.subject}` : f.check));
        return { adapter, answers, write, written, findings, checks };
    }

    const lost = () => Object.assign(new Error('connect ETIMEDOUT'), { code: 'ETIMEDOUT' });
    const isLost = err => err?.code === 'ETIMEDOUT';

    it('values are kept until the database takes them', () => {
        const { written, findings, checks } = setup('a', 'b');
        assert.deepStrictEqual(checks(), []);
        written('a', lost());
        written('a', lost());
        written('b', lost());
        assert.match(findings()[0].message.en, / 3 values of 2 datapoints .*connect ETIMEDOUT/);
        written('a');
        assert.match(findings()[0].message.en, / 1 values of 1 datapoints /);
        written('b');
        assert.deepStrictEqual(checks(), []);
    });

    it('kept values are still reported while they are being written again', () => {
        const { answers, write, written, findings, checks } = setup('a', 'b');
        written('a', lost());
        written('a', lost());
        write('a'); // no answer before the timeout of the connection
        assert.match(findings()[0].message.en, / 2 values of 1 datapoints /);

        // the write of another datapoint does not end the outage for them
        written('b');
        assert.match(findings()[0].message.en, / 2 values of 1 datapoints /);

        answers.shift()(lost());
        assert.match(findings()[0].message.en, / 3 values of 1 datapoints /);
        write('a');
        answers.shift()(null);
        assert.deepStrictEqual(checks(), []);
    });

    it('kept values that the database refuses are reported as refused, not as kept', () => {
        const { written, checks } = setup('a');
        written('a', lost());
        written('a', new Error('Data too long'));
        assert.deepStrictEqual(checks(), ['writeFailed a']);
    });

    it('a refused value is reported until a write of the datapoint works again', () => {
        const { written, checks } = setup('a', 'b');
        written('a', new Error('Data too long'));
        written('b', new Error('Data too long'));
        written('a');
        assert.deepStrictEqual(checks(), ['writeFailed b']);
    });

    it('a refused value is forgotten when the logging of the datapoint is enabled again', () => {
        const { adapter, written, checks } = setup('a');
        const obj = retention => ({ common: { custom: { 'sql.0': { enabled: true, retention } } } });
        written('a', new Error('Data too long'));
        // changed settings of a logged datapoint: still true
        adapter.reInit('a', 'a', 'a', obj(1_000_000));
        assert.deepStrictEqual(checks(), ['writeFailed a']);

        delete adapter.sqlDPs.a;
        assert.deepStrictEqual(checks(), []);
        adapter.reInit('a', 'a', 'a', obj(1_000_000));
        assert.deepStrictEqual(checks(), []);
    });
});
