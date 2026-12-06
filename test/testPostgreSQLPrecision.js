const assert = require('node:assert');

// #587: `val` of ts_number and ts_counter was REAL, a 4-byte float with about 7 significant digits, so a
// meter reading of 1234567.89 kWh came back as 1234567.9. New tables use DOUBLE PRECISION; tables of older
// versions keep REAL until they are converted with the ALTER TABLE from the README. This talks to the
// server directly - no js-controller - and belongs to the `test/testPostgreSQL*.js` glob of the
// PostgreSQL CI job.
const PostgreSQL = require('../build/lib/postgresql');

const VALUES = [12345.678, 1234567.8, 1234567.89, 98765432.1, 0.1 + 0.2, -0.000123456789];

function rows(index, table, values) {
    return values.map((val, i) => ({ table, state: { val, ts: 1000 + i, ack: true, q: 0 }, from: 1 }));
}

describe('Test the precision of numbers in PostgreSQL against a live server (#587)', function () {
    this.timeout(30000);

    let client = null;
    let unreachable = '';

    before(async function () {
        let pg;
        try {
            pg = require('pg');
        } catch (e) {
            unreachable = `pg is an optionalDependency and is not installed: ${e.message}`;
            return;
        }
        try {
            client = new pg.Client({
                host: '127.0.0.1',
                user: process.env.SQL_USER || 'postgres',
                password: process.env.SQL_PASS || '',
                database: 'postgres',
                connectionTimeoutMillis: 5000,
            });
            await client.connect();
        } catch (e) {
            // only a missing server skips the tests; an error of the statements below fails them
            unreachable = `${e.code || ''} ${e.message}`.trim();
            client = null;
            return;
        }
        // schemas of their own, so the database of the other tests is not touched
        for (const schema of ['iob_precision_new', 'iob_precision_old']) {
            await client.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
            await client.query(`CREATE SCHEMA ${schema}`);
        }
        await client.query('SET search_path TO iob_precision_new');
        for (const statement of PostgreSQL.init('ignored')) {
            await client.query(statement);
        }
        // the tables as versions before #587 created them
        await client.query('SET search_path TO iob_precision_old');
        await client.query(
            'CREATE TABLE ts_number (id INTEGER NOT NULL, ts BIGINT, val REAL, ack BOOLEAN, _from INTEGER, q INTEGER, PRIMARY KEY(id, ts))',
        );
        await client.query('CREATE TABLE ts_counter (id INTEGER NOT NULL, ts BIGINT, val REAL)');
    });

    after(async function () {
        if (client) {
            for (const schema of ['iob_precision_new', 'iob_precision_old']) {
                await client.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
            }
            await client.end();
        }
    });

    beforeEach(function () {
        if (!client) {
            console.log(`Skipped: no PostgreSQL at 127.0.0.1 (${unreachable})`);
            this.skip();
        }
    });

    it('new tables store the numbers as DOUBLE PRECISION', async function () {
        const { rows: columns } = await client.query(
            `SELECT table_name, data_type FROM information_schema.columns WHERE table_schema='iob_precision_new' AND column_name='val' AND table_name IN ('ts_number', 'ts_counter') ORDER BY table_name`,
        );
        assert.deepStrictEqual(
            columns.map(c => `${c.table_name}: ${c.data_type}`),
            ['ts_counter: double precision', 'ts_number: double precision'],
        );
    });

    for (const table of ['ts_number', 'ts_counter']) {
        it(`new tables: ${table} returns every digit`, async function () {
            await client.query('SET search_path TO iob_precision_new');
            for (const statement of PostgreSQL.insert('ignored', 1, rows(1, table, VALUES))) {
                await client.query(statement);
            }
            const { rows: stored } = await client.query(`SELECT val FROM ${table} WHERE id=1 ORDER BY ts`);
            assert.deepStrictEqual(
                stored.map(r => r.val),
                VALUES,
            );
        });
    }

    it('old tables (REAL) keep working, and the ALTER TABLE of the README converts them', async function () {
        await client.query('SET search_path TO iob_precision_old');
        for (const statement of PostgreSQL.insert('ignored', 2, rows(2, 'ts_number', [1234567.89, 98765432.1]))) {
            await client.query(statement);
        }
        let { rows: stored } = await client.query('SELECT val FROM ts_number WHERE id=2 ORDER BY ts');
        // what the issue is about: REAL keeps about 7 digits
        assert.deepStrictEqual(
            stored.map(r => r.val),
            [1234567.9, 98765430],
        );

        // via text, so the stored values keep their short form (a plain cast would turn 12345.678 into
        // 12345.677734375)
        await client.query(
            'ALTER TABLE ts_number ALTER COLUMN val TYPE DOUBLE PRECISION USING val::text::double precision',
        );
        await client.query(
            'ALTER TABLE ts_counter ALTER COLUMN val TYPE DOUBLE PRECISION USING val::text::double precision',
        );
        ({ rows: stored } = await client.query('SELECT val FROM ts_number WHERE id=2 ORDER BY ts'));
        assert.deepStrictEqual(
            stored.map(r => r.val),
            [1234567.9, 98765430],
        );
        for (const statement of PostgreSQL.insert('ignored', 3, rows(3, 'ts_number', VALUES))) {
            await client.query(statement);
        }
        ({ rows: stored } = await client.query('SELECT val FROM ts_number WHERE id=3 ORDER BY ts'));
        assert.deepStrictEqual(
            stored.map(r => r.val),
            VALUES,
        );
    });
});
