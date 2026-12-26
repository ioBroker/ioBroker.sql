const assert = require('node:assert');
const fs = require('node:fs');
const path = require('node:path');

// Imported from its own module, NOT from build/main: requiring main.js pulls in
// @iobroker/adapter-core, which calls process.exit(10) at load time when js-controller cannot be
// resolved - and js-controller is not a dependency of this repository. That is why this test can
// run in CI while its predecessor, which drove SqlAdapter.prototype.processMessage directly, could
// not. See https://github.com/ioBroker/ioBroker.sql/issues/527
const { guardUninitialized, COMMANDS_REQUIRING_DB } = require('../build/lib/messages');
const { SQLite3Client } = require('../build/lib/sqlite3-client');
const { createAdapter } = require('./lib/stubAdapter');

// Every command the adapter answers out of the database.
const DB_COMMANDS = [
    'getHistory',
    'getCounter',
    'destroy',
    'query',
    'update',
    'delete',
    'deleteAll',
    'deleteRange',
    'storeState',
    'getRawEntries',
    'getDatapoints',
    'getDpOverview',
    'getDpStatistics',
    'cleanupOrphaned',
];

// These answer from memory or only write objects, so they work before the dialect is known.
const DB_FREE_COMMANDS = ['features', 'enableHistory', 'disableHistory', 'getEnabledDPs', 'stopInstance'];

describe('Test guardUninitialized', function () {
    it('covers exactly the database-backed commands', function () {
        assert.deepStrictEqual([...COMMANDS_REQUIRING_DB].sort(), [...DB_COMMANDS].sort());
    });

    for (const command of DB_COMMANDS) {
        it(`rejects "${command}" while the dialect is unknown`, function () {
            const response = guardUninitialized(command, false);

            assert.ok(response, 'a response is returned instead of letting the handler run');
            assert.strictEqual(response.error, 'Adapter is not initialized yet');
            // the shape has to stay compatible with the getHistory/getCounter consumers
            assert.deepStrictEqual(response.result, []);
            assert.strictEqual(response.step, null);
        });
    }

    for (const command of DB_COMMANDS) {
        it(`lets "${command}" through once the dialect is known`, function () {
            assert.strictEqual(guardUninitialized(command, true), null);
        });
    }

    for (const command of DB_FREE_COMMANDS) {
        it(`never blocks "${command}", which needs no database`, function () {
            assert.strictEqual(guardUninitialized(command, false), null);
            assert.strictEqual(guardUninitialized(command, true), null);
        });
    }

    it('ignores an unknown command rather than blocking it', function () {
        assert.strictEqual(guardUninitialized('somethingElse', false), null);
    });
});

// The pure function above cannot catch the guard being dropped from processMessage(). Asserting
// against the compiled source keeps that wiring covered without importing it.
describe('Test processMessage wiring', function () {
    it('calls the guard before dispatching any command', function () {
        const main = fs.readFileSync(path.join(__dirname, '..', 'build', 'main.js'), 'utf8');

        // tsc emits the call as `(0, messages_1.guardUninitialized)(...)`. Matching a call pattern
        // rather than the bare name keeps this from being satisfied by the import alone.
        const call = /guardUninitialized\)?\(/.exec(main);
        assert.ok(call, 'processMessage must call guardUninitialized()');
        const guard = call.index;

        const dispatch = main.indexOf("msg.command === 'features'");
        assert.notStrictEqual(dispatch, -1, 'precondition: the command dispatch is recognizable');
        assert.ok(guard < dispatch, 'the guard has to run before the first command is dispatched');
    });
});

// With a stubbed adapter-core (see lib/stubAdapter.js) the handlers themselves can be called.
describe('Test every message is answered', function () {
    const wait = ms => new Promise(resolve => setTimeout(resolve, ms));

    function setup() {
        const adapter = createAdapter();
        adapter.config = { dbname: 'iobroker', dbtype: 'sqlite', maxConnections: 1 };
        adapter.sqlFuncs = { getHistory: () => 'SELECT 1;' };
        adapter.setConnected = () => {};
        adapter.setTimeout = (cb, ms) => setTimeout(cb, ms);
        adapter.clearTimeout = timer => clearTimeout(timer);
        const answers = [];
        // over the message bus only JSON arrives
        adapter.sendTo = (_to, _command, answer, callback) =>
            answers.push({ callback, answer: JSON.parse(JSON.stringify(answer)) });
        const send = (command, message, callback = { id: 1 }) =>
            adapter.processMessage({ from: 'system.adapter.admin.0', command, message, callback });
        return { adapter, answers, send };
    }

    it('an unknown command gets an error, unless nobody waits for an answer', function () {
        const { answers, send } = setup();
        send('getHistorry', {});
        assert.deepStrictEqual(answers, [{ callback: { id: 1 }, answer: { error: 'Unknown command: getHistorry' } }]);
        send('getHistorry', {}, null);
        assert.strictEqual(answers.length, 1);
    });

    it('storeState with an empty entry stores the others and reports it', async function () {
        const { adapter, answers, send } = setup();
        const stored = [];
        adapter.pushHelper = (id, state, cb) => {
            stored.push([id, state.val]);
            cb();
        };
        adapter.sqlDPs.a = { config: {}, type: 0 };
        send('storeState', [{ id: 'a', state: { val: 1, ts: 1 } }, null, { id: 'a', state: { val: 2, ts: 2 } }]);
        await wait(10);
        assert.deepStrictEqual(stored, [
            ['a', 1],
            ['a', 2],
        ]);
        assert.strictEqual(answers.length, 1);
        assert.strictEqual(answers[0].answer.successCount, 2);
        assert.strictEqual(answers[0].answer.errors.length, 1);
    });

    it('a connection test that throws before the connect is answered', async function () {
        const { answers, send } = setup();
        send('test', { config: 'abc' });
        send('test', { config: { dbtype: 'sqlite', fileName: 5 } });
        await wait(10);
        assert.strictEqual(answers.length, 2);
        assert.ok(answers.every(({ answer }) => typeof answer.error === 'string' && answer.error));
    });

    it('two connection tests at the same time get one answer each, their own', async function () {
        const { connect, execute, disconnect } = SQLite3Client.prototype;
        const isSlow = client => client.options.fileName === '/slow.db';
        SQLite3Client.prototype.connect = function (cb) {
            setTimeout(cb, isSlow(this) ? 60 : 20);
        };
        // the connect works and the statement fails: that is the result the shared timer swallowed
        SQLite3Client.prototype.execute = function (_sql, cb) {
            cb(isSlow(this) ? new Error('cannot read /slow.db') : null, []);
        };
        SQLite3Client.prototype.disconnect = () => {};
        try {
            const { answers, send } = setup();
            send('test', { config: { dbtype: 'sqlite', fileName: '/slow.db' } }, { id: 'slow' });
            send('test', { config: { dbtype: 'sqlite', fileName: '/fast.db' } }, { id: 'fast' });
            await wait(120);
            assert.deepStrictEqual(answers, [
                { callback: { id: 'fast' }, answer: { error: null } },
                { callback: { id: 'slow' }, answer: { error: 'cannot read /slow.db' } },
            ]);
        } finally {
            Object.assign(SQLite3Client.prototype, { connect, execute, disconnect });
        }
    });

    it('a connection test that times out is answered once', async function () {
        const { connect } = SQLite3Client.prototype;
        SQLite3Client.prototype.connect = cb => setTimeout(() => cb(new Error('too late')), 40);
        try {
            const { adapter, answers, send } = setup();
            adapter.setTimeout = cb => setTimeout(cb, 10);
            send('test', { config: { dbtype: 'sqlite', fileName: '/a.db' } });
            await wait(80);
            assert.deepStrictEqual(
                answers.map(a => a.answer),
                [{ error: 'connect timeout' }],
            );
        } finally {
            SQLite3Client.prototype.connect = connect;
        }
    });

    it('getHistory of all IDs reports a database error, and keeps the rows that could be read', function () {
        const { adapter, answers, send } = setup();
        const options = { start: 1000, end: 2000, aggregate: 'none' };
        // no connection: every table fails
        send('getHistory', { id: '*', options });
        assert.strictEqual(answers.length, 1);
        assert.match(answers[0].answer.error, /No database connection/);

        adapter.getDataFromDB = (table, _options, cb) =>
            table === 'ts_number' ? cb(null, [{ ts: 1500, val: 1 }]) : cb(new Error('no such table'));
        send('getHistory', { id: '*', options });
        assert.strictEqual(answers.length, 2);
        assert.strictEqual(answers[1].answer.error, undefined);
        assert.ok(answers[1].answer.result.some(row => row.ts === 1500 && row.val === 1));
        assert.ok(adapter.logs.some(line => line.startsWith('warn:') && line.includes('no such table')));
    });

    it('enableHistory and disableHistory send the reason of an error as text', function () {
        const { adapter, answers, send } = setup();
        adapter.extendForeignObject = (_id, _obj, cb) => cb(new Error('permission denied'));
        send('enableHistory', { id: 'a.0.b' });
        send('disableHistory', { id: 'a.0.b' });
        assert.deepStrictEqual(
            answers.map(a => a.answer),
            [{ error: 'permission denied' }, { error: 'permission denied' }],
        );
    });
});
