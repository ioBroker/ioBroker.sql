const assert = require('node:assert');

// #587: `val` of ts_number and ts_counter was REAL, a 4-byte float with about 7 significant digits, so a
// meter reading of 12345.678 came back as 12345.677734375. New tables use FLOAT (8 bytes); tables of
// older versions keep REAL until they are converted with the ALTER TABLE from the README. This talks to
// the server directly - no js-controller - and belongs to the `test/testMSSQL*.js` glob of the MS SQL
// CI job.
const MSSQL = require('../build/lib/mssql');

const HOST = '127.0.0.1';
const USER = process.env.SQL_USER || 'sa';
const PASS = process.env.SQL_PASS || 'Password12!';
// created and dropped by the test itself, never the real `iobroker` database
const NEW = '__iob-precision-new__';
const OLD = '__iob-precision-old__';

const VALUES = [12345.678, 1234567.8, 1234567.89, 98765432.1, 0.1 + 0.2, -0.000123456789];

function rows(table, values) {
    return values.map((val, i) => ({ table, state: { val, ts: 1000 + i, ack: true, q: 0 }, from: 1 }));
}

describe('Test the precision of numbers in MS SQL against a live server (#587)', function () {
    this.timeout(60000);

    let pool = null;
    let unreachable = '';
    const query = async sql => (await pool.request().query(sql)).recordset || [];

    before(async function () {
        let mssql;
        try {
            mssql = require('mssql');
        } catch (e) {
            unreachable = `mssql is an optionalDependency and is not installed: ${e.message}`;
            return;
        }
        try {
            pool = await new mssql.ConnectionPool({
                server: HOST,
                user: USER,
                password: PASS,
                options: { encrypt: false, trustServerCertificate: true },
                connectionTimeout: 10000,
            }).connect();
        } catch (e) {
            // only a missing server skips the tests; an error of the statements below fails them
            unreachable = `${e.code || ''} ${e.message}`.trim();
            pool = null;
            return;
        }
        for (const db of [NEW, OLD]) {
            await query(`IF DB_ID(N'${db}') IS NOT NULL DROP DATABASE [${db}]`);
        }
        for (const statement of MSSQL.init(NEW)) {
            await query(statement);
        }
        // the tables as versions before #587 created them
        await query(`CREATE DATABASE [${OLD}]`);
        await query(
            `CREATE TABLE [${OLD}].dbo.ts_number (id INTEGER, ts BIGINT, val REAL, ack BIT, _from INTEGER, q INTEGER)`,
        );
        await query(`CREATE TABLE [${OLD}].dbo.ts_counter (id INTEGER, ts BIGINT, val REAL)`);
    });

    after(async function () {
        if (pool) {
            for (const db of [NEW, OLD]) {
                await query(`IF DB_ID(N'${db}') IS NOT NULL DROP DATABASE [${db}]`).catch(() => {});
            }
            await pool.close();
        }
    });

    beforeEach(function () {
        if (!pool) {
            console.log(`Skipped: no MS SQL at ${HOST} (${unreachable})`);
            this.skip();
        }
    });

    it('new tables store the numbers as FLOAT (8 bytes)', async function () {
        const columns = await query(
            `SELECT t.name AS t, TYPE_NAME(c.user_type_id) AS type, c.max_length AS len FROM [${NEW}].sys.columns c ` +
                `JOIN [${NEW}].sys.tables t ON t.object_id = c.object_id WHERE c.name = 'val' AND t.name IN ('ts_number', 'ts_counter') ORDER BY t.name`,
        );
        assert.deepStrictEqual(
            columns.map(c => `${c.t}: ${c.type}(${c.len})`),
            ['ts_counter: float(8)', 'ts_number: float(8)'],
        );
    });

    for (const table of ['ts_number', 'ts_counter']) {
        it(`new tables: ${table} returns every digit`, async function () {
            for (const statement of MSSQL.insert(NEW, 1, rows(table, VALUES))) {
                await query(statement);
            }
            const stored = await query(`SELECT val FROM [${NEW}].dbo.${table} WHERE id=1 ORDER BY ts`);
            assert.deepStrictEqual(
                stored.map(r => r.val),
                VALUES,
            );
        });
    }

    it('old tables (REAL) keep working, and the ALTER TABLE of the README converts them', async function () {
        for (const statement of MSSQL.insert(OLD, 2, rows('ts_number', [12345.678]))) {
            await query(statement);
        }
        let stored = await query(`SELECT val FROM [${OLD}].dbo.ts_number WHERE id=2`);
        // what the issue is about: REAL keeps the nearest 4-byte float
        assert.strictEqual(stored[0].val, Math.fround(12345.678));

        await query(`ALTER TABLE [${OLD}].dbo.ts_number ALTER COLUMN val FLOAT`);
        await query(`ALTER TABLE [${OLD}].dbo.ts_counter ALTER COLUMN val FLOAT`);
        for (const statement of MSSQL.insert(OLD, 3, rows('ts_number', VALUES))) {
            await query(statement);
        }
        stored = await query(`SELECT val FROM [${OLD}].dbo.ts_number WHERE id=3 ORDER BY ts`);
        assert.deepStrictEqual(
            stored.map(r => r.val),
            VALUES,
        );
    });
});
