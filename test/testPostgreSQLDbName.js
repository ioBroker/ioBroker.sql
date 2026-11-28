/* jshint -W097 */
/*jslint node: true */
/*jshint expr: true*/
const assert = require('node:assert');
const { Client } = require('pg');
const setup = require('./lib/setup');

let objects = null;
let states = null;
let onStateChanged = null;
let sendToID = 1;

const adapterShortName = setup.adapterName.substring(setup.adapterName.indexOf('.') + 1);

// A database name with upper case letters and a dash. Unquoted, PostgreSQL folded
// `CREATE DATABASE IoBroker-Test` to lower case or refused the dash; the adapter then connected to
// the name as configured, failed and tried to create it again every 30 s (#587).
const DB_NAME = 'IoBroker-Test';

const SUPER_USER = process.env.SQL_USER || 'postgres';
const SUPER_PASS = process.env.SQL_PASS || '';

async function query(database, sql) {
    const client = new Client({ host: '127.0.0.1', port: 5432, user: SUPER_USER, password: SUPER_PASS, database });
    await client.connect();
    try {
        return await client.query(sql);
    } finally {
        await client.end();
    }
}

function checkConnectionOfAdapter(cb, counter) {
    counter ||= 0;
    if (counter > 240) {
        cb?.('Cannot check connection');
        return;
    }

    states.getState(`system.adapter.${adapterShortName}.0.alive`, (err, state) => {
        if (err) {
            console.error(`${adapterShortName}:${err}`);
        }
        if (state && state.val) {
            cb?.();
        } else {
            setTimeout(() => checkConnectionOfAdapter(cb, counter + 1), 250);
        }
    });
}

function sendTo(target, command, message, callback) {
    onStateChanged = function (id, state) {
        if (id === 'messagebox.system.adapter.test.0') {
            callback(state.message);
        }
    };

    states.pushMessage(`system.adapter.${target}`, {
        command: command,
        message: message,
        from: 'system.adapter.test.0',
        callback: {
            message: message,
            id: sendToID++,
            ack: false,
            time: new Date().getTime(),
        },
    });
}

describe(`Test ${__filename}`, function () {
    before(`Test ${__filename} Start js-controller`, function (_done) {
        this.timeout(600000); // because of first install from npm
        setup.adapterStarted = false;

        query('postgres', `DROP DATABASE IF EXISTS "${DB_NAME}"`)
            .then(() => {
                setup.setupController(async function () {
                    const config = await setup.getAdapterConfig();
                    config.common.enabled = true;
                    config.common.loglevel = 'debug';

                    config.native.host = '127.0.0.1';
                    config.native.port = 5432;
                    config.native.dbtype = 'postgresql';
                    config.native.user = SUPER_USER;
                    config.native.password = SUPER_PASS;
                    config.native.dbname = DB_NAME;

                    await setup.setAdapterConfig(config.common, config.native);

                    setup.startController(
                        true,
                        function (id, obj) {},
                        function (id, state) {
                            if (onStateChanged) onStateChanged(id, state);
                        },
                        async (_objects, _states) => {
                            objects = _objects;
                            states = _states;
                            await objects.setObjectAsync('system.adapter.test.0', { common: {}, type: 'instance' });
                            states.subscribeMessage('system.adapter.test.0');
                            _done();
                        },
                    );
                });
            })
            .catch(_done);
    });

    it(`Test ${__filename}: creates the database with the name as configured and connects to it`, function (done) {
        this.timeout(120000);
        checkConnectionOfAdapter(function (error) {
            assert.ok(!error, error);
            let tries = 0;
            const poll = () => {
                states.getState(`${adapterShortName}.0.info.connection`, (err, state) => {
                    assert.ok(!err, err);
                    if (state && state.val === true) {
                        return done();
                    }
                    if (++tries > 200) {
                        return done(new Error(`the adapter never connected to "${DB_NAME}"`));
                    }
                    setTimeout(poll, 250);
                });
            };
            poll();
        });
    });

    it(`Test ${__filename}: the database keeps its case, and the tables are in it`, async function () {
        this.timeout(60000);
        const res = await query(
            'postgres',
            `SELECT datname FROM pg_database WHERE lower(datname) = lower('${DB_NAME}')`,
        );
        assert.deepStrictEqual(
            res.rows.map(r => r.datname),
            [DB_NAME],
        );
        const expectedTables = ['datapoints', 'sources', 'ts_bool', 'ts_counter', 'ts_number', 'ts_string'];
        let tables = [];
        for (let i = 0; i < 100; i++) {
            const res = await query(
                DB_NAME,
                `SELECT table_name FROM information_schema.tables WHERE table_schema='public' ORDER BY table_name`,
            );
            tables = res.rows.map(r => r.table_name);
            if (expectedTables.every(table => tables.includes(table))) {
                break;
            }
            await new Promise(resolve => setTimeout(resolve, 200));
        }
        assert.deepStrictEqual(tables, expectedTables);
    });

    after(`Test ${__filename} Stop js-controller`, function (done) {
        this.timeout(60000);
        setup.stopController(function () {
            query('postgres', `DROP DATABASE IF EXISTS "${DB_NAME}" WITH (FORCE)`)
                .then(() => setTimeout(done, 2000))
                .catch(() => setTimeout(done, 2000));
        });
    });
});
