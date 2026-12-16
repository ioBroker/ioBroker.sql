const assert = require('node:assert');

// Needs build/: like testErrors.js, it reads the module of its own and not build/main.js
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
