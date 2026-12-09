/* jshint -W097 */
/*jslint node: true */
/*jshint expr: true*/
const assert = require('node:assert');
const crypto = require('node:crypto');
const { Client } = require('pg');
const setup = require('./lib/setup');

// The database login from the system credentials (`system.credentials.<name>`, admin: Settings → Credentials):
// the instance has a user that does not exist and no password, so it can only connect with the login of the
// credential. The credential is created before the adapter starts, encrypted like the admin does it.

let objects = null;
let states = null;
let onMessage = null;
let sendToID = 1;

const adapterShortName = setup.adapterName.substring(setup.adapterName.indexOf('.') + 1);

// A database of its own, so this file neither reads nor leaves rows in the "iobroker" database that
// testPostgreSQL.js asserts on when the glob runs them in one process.
const DB_NAME = 'iob_credentials';
const CREDENTIAL_ID = 'system.credentials.sqltest';

const SUPER_USER = process.env.SQL_USER || 'postgres';
const SUPER_PASS = process.env.SQL_PASS || '';

async function asSuperuser(statements) {
    const client = new Client({
        host: '127.0.0.1',
        port: 5432,
        user: SUPER_USER,
        password: SUPER_PASS,
        database: 'postgres',
    });
    await client.connect();
    try {
        const results = [];
        for (const sql of statements) {
            results.push(await client.query(sql));
        }
        return results;
    } finally {
        await client.end();
    }
}

// As js-controller's `encrypt()`, which the admin uses for the secret fields of a credential
function encrypt(secret, value) {
    if (!/^[0-9a-f]{48}$/.test(secret)) {
        return setup.encrypt(secret, value);
    }
    const iv = crypto.randomBytes(16);
    const cipher = crypto.createCipheriv('aes-192-cbc', Buffer.from(secret, 'hex'), iv);
    const encrypted = Buffer.concat([cipher.update(value), cipher.final()]);
    return `$/aes-192-cbc:${iv.toString('hex')}:${encrypted.toString('hex')}`;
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

// `from` decides where the answer goes: the test instance, or the admin for "Test connection"
function sendTo(target, command, message, callback, from = 'system.adapter.test.0') {
    onMessage = function (id, state) {
        if (id === `messagebox.${from}`) {
            callback(state.message);
        }
    };

    states.pushMessage(`system.adapter.${target}`, {
        command,
        message,
        from,
        callback: {
            message,
            id: sendToID++,
            ack: false,
            time: Date.now(),
        },
    });
}

function testConfig(credentialId) {
    return {
        config: {
            dbtype: 'postgresql',
            host: '127.0.0.1',
            port: 5432,
            user: 'nobody',
            password: '',
            credentialId,
            dbname: DB_NAME,
        },
    };
}

describe(`Test ${__filename}`, function () {
    before(`Test ${__filename} Start js-controller`, function (_done) {
        this.timeout(600000); // because of first install from npm
        setup.adapterStarted = false;

        asSuperuser([`DROP DATABASE IF EXISTS ${DB_NAME}`])
            .then(() => {
                setup.setupController(async function () {
                    const config = await setup.getAdapterConfig();
                    config.common.enabled = true;
                    config.common.loglevel = 'debug';

                    config.native.enableDebugLogs = true;
                    config.native.host = '127.0.0.1';
                    config.native.port = 5432;
                    config.native.dbtype = 'postgresql';
                    // no such user and no password: only the credential can log in
                    config.native.user = 'nobody';
                    config.native.password = '';
                    config.native.credentialId = CREDENTIAL_ID;
                    config.native.dbname = DB_NAME;

                    await setup.setAdapterConfig(config.common, config.native);

                    // the adapter is started below, once the credential exists
                    setup.startController(
                        false,
                        () => {},
                        (id, state) => onMessage?.(id, state),
                        async (_objects, _states) => {
                            objects = _objects;
                            states = _states;

                            for (const instance of ['test.0', 'admin.0']) {
                                await objects.setObjectAsync(`system.adapter.${instance}`, {
                                    common: {},
                                    type: 'instance',
                                });
                                states.subscribeMessage(`system.adapter.${instance}`);
                            }

                            const systemConfig = await objects.getObjectAsync('system.config');
                            await objects.setObjectAsync(CREDENTIAL_ID, {
                                type: 'config',
                                common: { name: 'SQL test' },
                                native: {
                                    type: 'custom',
                                    form: 'login',
                                    version: 1,
                                    encryptedFields: ['password'],
                                    login: SUPER_USER,
                                    password: encrypt(systemConfig.native.secret, SUPER_PASS),
                                },
                            });

                            setup.startAdapter(objects, states, () => _done());
                        },
                    );
                });
            })
            .catch(_done);
    });

    it(`Test ${__filename}: adapter connects with the login of the credential`, function (done) {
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
                        return done(new Error('adapter never reported a connection'));
                    }
                    setTimeout(poll, 250);
                });
            };
            poll();
        });
    });

    it(`Test ${__filename}: the adapter is logged in as the user of the credential`, function (done) {
        this.timeout(30000);
        sendTo('sql.0', 'query', 'SELECT current_user AS who', function (result) {
            console.log(`Credentials: adapter session = ${JSON.stringify(result.result)}`);
            assert.ok(!result.error, `query error: ${result.error}`);
            assert.strictEqual(result.result[0].who, SUPER_USER);
            done();
        });
    });

    it(`Test ${__filename}: control - the user of the instance cannot log in`, function (done) {
        this.timeout(30000);
        // without the credential the test connects with "nobody" and fails, so the connection above came from it
        sendTo('sql.0', 'test', testConfig(''), function (result) {
            console.log(`Credentials: test without credential = ${JSON.stringify(result)}`);
            assert.ok(result.error, 'the user "nobody" could log in');
            done();
        });
    });

    it(`Test ${__filename}: "Test connection" of the admin uses the credential`, function (done) {
        this.timeout(30000);
        sendTo(
            'sql.0',
            'test',
            testConfig(CREDENTIAL_ID),
            function (result) {
                console.log(`Credentials: test of the admin = ${JSON.stringify(result)}`);
                assert.strictEqual(result.error, null);
                done();
            },
            'system.adapter.admin.0',
        );
    });

    it(`Test ${__filename}: "Test connection" with a credential that does not exist fails`, function (done) {
        this.timeout(30000);
        sendTo(
            'sql.0',
            'test',
            testConfig('system.credentials.doesnotexist'),
            function (result) {
                console.log(`Credentials: test with a missing credential = ${JSON.stringify(result)}`);
                assert.match(String(result.error), /Cannot read the login from "system\.credentials\.doesnotexist"/);
                done();
            },
            'system.adapter.admin.0',
        );
    });

    it(`Test ${__filename}: "Test connection" from a script does not get the stored password`, function (done) {
        this.timeout(30000);
        // a script could name its own host and receive the password, a PostgreSQL server may ask for it in plain text
        sendTo('sql.0', 'test', testConfig(CREDENTIAL_ID), function (result) {
            console.log(`Credentials: test from a script = ${JSON.stringify(result)}`);
            assert.strictEqual(result.error, 'Only the admin can test a connection with a stored credential');
            done();
        });
    });

    after(`Test ${__filename} Stop js-controller`, function (done) {
        this.timeout(60000);
        setup.stopController(function (normalTerminated) {
            console.log(`Credentials: Adapter normal terminated: ${normalTerminated}`);
            asSuperuser([`DROP DATABASE IF EXISTS ${DB_NAME} WITH (FORCE)`])
                .then(() => setTimeout(done, 2000))
                .catch(() => setTimeout(done, 2000));
        });
    });
});
