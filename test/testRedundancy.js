const assert = require('node:assert');
const { createAdapter } = require('./lib/stubAdapter');
const { hasOwnDatabase, planReplay, removeUnstable } = require('../build/lib/redundancy');

const DIALECTS = {
    mysql: require('../build/lib/mysql'),
    postgresql: require('../build/lib/postgresql'),
    mssql: require('../build/lib/mssql'),
    sqlite: require('../build/lib/sqlite'),
};

// In a redundant pair of js-controller the instance runs on both hosts. With a database on every host both write all the
// time. With a common one only the master does, and the other host adds what the master had only in its memory.

const change = (ts, val, lc = ts) => ({ val, ts, lc, ack: true, q: 0, from: 'system.adapter.javascript.0' });

describe('Test redundancy: own or common database', function () {
    it('it is the own one if the server is on the same host', function () {
        for (const host of [
            'localhost',
            'LOCALHOST',
            '127.0.0.1',
            '127.0.1.1',
            '::1',
            '[::1]',
            ' localhost ',
            '/var/run',
        ]) {
            assert.strictEqual(hasOwnDatabase({ host }), true, host);
        }
        for (const host of ['', undefined, '192.168.1.5', 'localhost.example.com', 'db', '10.127.0.1']) {
            assert.strictEqual(hasOwnDatabase({ host }), false, String(host));
        }
        assert.strictEqual(hasOwnDatabase({ socketPath: '/run/mysqld/mysqld.sock' }), true);
        // the container only runs on the master
        assert.strictEqual(hasOwnDatabase({ host: '127.0.0.1', isInDocker: true }), false);
    });

    /** Start on the slave, and return what the adapter asked js-controller for */
    async function start(config, specific) {
        const adapter = createAdapter();
        const steps = [];
        adapter.config = config;
        adapter.redundancy = {
            role: 'slave',
            receiveCommands: () => steps.push('receiveCommands'),
            startContainers: async () => steps.push('startContainers'),
            syncRecords: () => {},
            isHostSpecific: setting => !!specific?.includes(setting),
            rememberChanges: async () => steps.push('rememberChanges'),
            whenActive: async () => steps.push('whenActive'),
        };
        adapter.main = async () => steps.push('main');
        await adapter.options.ready();
        return steps;
    }

    it('the slave writes into the own one at once', async function () {
        const steps = ['receiveCommands', 'main'];
        assert.deepStrictEqual(await start({ dbtype: 'postgresql', host: 'localhost' }), steps);
        assert.deepStrictEqual(
            await start({ dbtype: 'mysql', host: '', socketPath: '/run/mysqld/mysqld.sock' }),
            steps,
        );
        assert.deepStrictEqual(await start({ dbtype: 'sqlite', fileName: '/tmp/sqlite.db' }), steps);
        // the user has set another address for each host
        assert.deepStrictEqual(await start({ dbtype: 'mssql', host: '192.168.1.11' }, ['host']), steps);
        assert.deepStrictEqual(await start({ dbtype: 'mysql', host: 'localhost', dockerMysql: { enabled: true } }), [
            'receiveCommands',
            'startContainers',
            'main',
        ]);
    });

    it('the slave waits if there is only one', async function () {
        const steps = ['rememberChanges', 'whenActive', 'main'];
        assert.deepStrictEqual(await start({ dbtype: 'postgresql', host: '192.168.1.5' }), steps);
        // another user, but the same database
        assert.deepStrictEqual(await start({ dbtype: 'postgresql', host: '192.168.1.5' }, ['user']), steps);
        // the setting of the socket is only used for MySQL
        assert.deepStrictEqual(
            await start({ dbtype: 'mssql', host: 'db', socketPath: '/run/mysqld/mysqld.sock' }),
            steps,
        );
    });

    it('nothing changes without a pair', async function () {
        const adapter = createAdapter();
        const steps = [];
        adapter.config = { dbtype: 'mysql', host: 'localhost' };
        adapter.main = async () => steps.push('main');
        await adapter.options.ready();
        assert.deepStrictEqual(steps, ['main']);
    });
});

describe('Test redundancy: what is missing', function () {
    const now = 100_000_000;
    const minute = 60_000;
    const states = [1, 2, 3, 4].map(i => change(now - 20 * minute + i * minute, i));

    it('is everything after the last stored value', function () {
        assert.deepStrictEqual(planReplay({ since: now - 20 * minute, states }, states[1].ts, minute, now), {
            before: states[1],
            missing: states.slice(2),
            gapEnd: null,
        });
    });

    it('is not known if the slave has just started', function () {
        const since = now - minute / 2;
        assert.strictEqual(planReplay({ since, states: [] }, null, minute, now).gapEnd, since);
        assert.strictEqual(planReplay({ since, states: [] }, now - minute / 4, minute, now).gapEnd, null);
    });

    it('does not have values that were not stable', function () {
        const list = [change(0, 1), change(10, 2), change(12, 3), change(14, 3, 12), change(30, 4)];
        assert.deepStrictEqual(
            removeUnstable(list, 5).map(({ ts }) => ts),
            [0, 12, 30],
        );
    });
});

describe('Test redundancy: the time of the last values', function () {
    for (const [dialect, { getLastTimestamps }] of Object.entries(DIALECTS)) {
        it(`${dialect}: is read per datapoint, by the index`, function () {
            const statement = getLastTimestamps('iobroker', 'ts_number', 0, 1000, 2000);
            assert.ok(!statement.includes('GROUP BY'), statement);
            assert.strictEqual(statement.match(/t\.ts>=1000 AND t\.ts<=2000/g).length, 2, statement);
            assert.match(statement, /d\.type=0;$/);
        });
    }
});
