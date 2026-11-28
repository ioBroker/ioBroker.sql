const assert = require('node:assert');
// Imported from its own module, NOT from build/main: requiring main.js pulls in
// @iobroker/adapter-core, which calls process.exit(10) at load time when js-controller cannot be
// resolved - and js-controller is not a dependency of this repository.
const { buildMySQLOptions, splitServer } = require('../build/lib/connection-options');
const { quotePgIdentifier } = require('../build/lib/sql-string');

function config(overrides = {}) {
    return {
        dbtype: 'mysql',
        host: 'localhost',
        socketPath: '',
        port: 3306,
        user: 'iobroker',
        password: 'secret',
        encrypt: false,
        rejectUnauthorized: false,
        ...overrides,
    };
}

describe('Test buildMySQLOptions', function () {
    it('uses host and port when no socket is configured', function () {
        const options = buildMySQLOptions(config());

        assert.strictEqual(options.host, 'localhost');
        assert.strictEqual(options.port, 3306);
        assert.strictEqual(options.socketPath, undefined);
    });

    it('uses the socket and drops host and port when one is configured', function () {
        const options = buildMySQLOptions(config({ socketPath: '/var/run/mysqld/mysqld.sock' }));

        assert.strictEqual(options.socketPath, '/var/run/mysqld/mysqld.sock');
        // mysql2 ignores host/port for a socket connection, so passing them on would only make the
        // logged options and the error messages misleading
        assert.strictEqual(options.host, undefined);
        assert.strictEqual(options.port, undefined);
    });

    it('keeps credentials either way', function () {
        for (const socketPath of ['', '/tmp/mysql.sock']) {
            const options = buildMySQLOptions(config({ socketPath }));
            assert.strictEqual(options.user, 'iobroker', `socketPath=${JSON.stringify(socketPath)}`);
            assert.strictEqual(options.password, 'secret', `socketPath=${JSON.stringify(socketPath)}`);
        }
    });

    it('passes ssl through for a socket connection too', function () {
        const plain = buildMySQLOptions(config({ socketPath: '/tmp/mysql.sock' }));
        assert.strictEqual(plain.ssl, undefined, 'no ssl when encrypt is off');

        const encrypted = buildMySQLOptions(
            config({ socketPath: '/tmp/mysql.sock', encrypt: true, rejectUnauthorized: true }),
        );
        assert.deepStrictEqual(encrypted.ssl, { rejectUnauthorized: true });
    });

    it('omits an empty port rather than sending 0', function () {
        const options = buildMySQLOptions(config({ port: 0 }));
        assert.strictEqual(options.port, undefined);
    });

    it('falls back to empty credentials instead of undefined', function () {
        const options = buildMySQLOptions(config({ user: '', password: '' }));
        assert.strictEqual(options.user, '');
        assert.strictEqual(options.password, '');
    });
});

describe('Test splitServer (MS SQL host with port, #587)', function () {
    it('takes the port of host:port', function () {
        assert.deepStrictEqual(splitServer('db.example:1433'), { server: 'db.example', port: 1433 });
        assert.deepStrictEqual(splitServer('192.168.1.5:1434'), { server: '192.168.1.5', port: 1434 });
    });

    it('keeps a host without port', function () {
        assert.deepStrictEqual(splitServer('db.example'), { server: 'db.example' });
        assert.deepStrictEqual(splitServer('db.example\\SQLEXPRESS'), { server: 'db.example\\SQLEXPRESS' });
    });

    it('keeps an IPv6 address whole, it used to be cut at the first colon', function () {
        assert.deepStrictEqual(splitServer('2001:db8::1'), { server: '2001:db8::1' });
        assert.deepStrictEqual(splitServer('::1'), { server: '::1' });
        assert.deepStrictEqual(splitServer('fe80::1:1433'), { server: 'fe80::1:1433' });
    });

    it('takes the port of an IPv6 address in brackets', function () {
        assert.deepStrictEqual(splitServer('[2001:db8::1]:1433'), { server: '2001:db8::1', port: 1433 });
        assert.deepStrictEqual(splitServer('[::1]'), { server: '::1' });
    });
});

describe('Test quotePgIdentifier (PostgreSQL database name, #587)', function () {
    it('quotes the name and doubles a double quote', function () {
        assert.strictEqual(quotePgIdentifier('iobroker'), '"iobroker"');
        assert.strictEqual(quotePgIdentifier('IoBroker-Test'), '"IoBroker-Test"');
        assert.strictEqual(quotePgIdentifier('a"b'), '"a""b"');
    });
});

describe('Test the SQLite connection waits for a lock of another process (#587)', function () {
    const fs = require('node:fs');
    const os = require('node:os');
    const path = require('node:path');
    const { SQLite3ConnectionFactory } = require('../build/lib/sqlite3-client');

    it('an insert waits for an exclusive lock instead of failing with SQLITE_BUSY', function (done) {
        this.timeout(10000);
        let sqlite3;
        try {
            sqlite3 = require('sqlite3');
        } catch {
            return this.skip();
        }
        const fileName = path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'iob-sql-busy-')), 'test.db');
        const other = new sqlite3.Database(fileName);
        other.serialize(() => {
            other.run('CREATE TABLE t (v INTEGER)');
            // e.g. a backup or a viewer that holds the file
            other.run('BEGIN EXCLUSIVE');
            other.run('INSERT INTO t VALUES (1)', () => {
                const factory = new SQLite3ConnectionFactory();
                factory.openConnection({ fileName }, (err, db) => {
                    assert.ifError(err);
                    const started = Date.now();
                    factory.execute(db, 'INSERT INTO t VALUES (2)', err => {
                        assert.ifError(err);
                        assert.ok(Date.now() - started >= 1900, 'it waited for the lock');
                        db.all('SELECT v FROM t ORDER BY v', [], (err, rows) => {
                            assert.ifError(err);
                            assert.deepStrictEqual(
                                rows.map(r => r.v),
                                [1, 2],
                            );
                            factory.closeConnection(db, () => other.close(() => done()));
                        });
                    });
                    // longer than the 1 s sqlite3 waits by default
                    setTimeout(() => other.run('COMMIT'), 2000);
                });
            });
        });
    });
});
