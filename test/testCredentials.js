const assert = require('node:assert');
const { EventEmitter } = require('node:events');
const { readDbLogin, toDbLogin, usesStoredCredential, watchDbLogin } = require('../build/lib/credentials');

// The database login can come from the central credential storage (`system.credentials.<name>`) instead of
// `user`/`password` of the instance. The fake adapter "encrypts" by prefixing `enc:`.
function fakeAdapter(objects) {
    const adapter = new EventEmitter();
    adapter.logs = [];
    adapter.subscribed = [];
    adapter.log = {
        warn: text => adapter.logs.push(`warn: ${text}`),
        error: text => adapter.logs.push(`error: ${text}`),
    };
    adapter.getForeignObjectAsync = async id => objects[id] || null;
    adapter.decrypt = value => value.replace(/^enc:/, '');
    adapter.subscribeForeignObjectsAsync = async id => adapter.subscribed.push(id);
    adapter.unsubscribeForeignObjectsAsync = async id =>
        (adapter.subscribed = adapter.subscribed.filter(other => other !== id));
    return adapter;
}

function loginObject(id, login, password) {
    return {
        _id: id,
        type: 'config',
        common: { name: 'MySQL' },
        native: {
            type: 'custom',
            form: 'login',
            version: 1,
            encryptedFields: ['password'],
            login,
            password: `enc:${password}`,
        },
    };
}

const ID = 'system.credentials.mysql';

describe('Test the database login from the system credentials', function () {
    it('only a server database without the docker MySQL uses a stored credential', function () {
        assert.strictEqual(usesStoredCredential({ credentialId: ID, dbtype: 'mysql' }), true);
        assert.strictEqual(usesStoredCredential({ credentialId: ID, dbtype: 'postgresql', dockerMysql: {} }), true);
        assert.strictEqual(usesStoredCredential({ credentialId: '', dbtype: 'mysql' }), false);
        assert.strictEqual(usesStoredCredential({ dbtype: 'mysql' }), false);
        // SQLite has no login
        assert.strictEqual(usesStoredCredential({ credentialId: ID, dbtype: 'sqlite' }), false);
        // the container has a login of its own
        assert.strictEqual(
            usesStoredCredential({ credentialId: ID, dbtype: 'mysql', dockerMysql: { enabled: true } }),
            false,
        );
    });

    it('reads and decrypts user and password', async function () {
        const adapter = fakeAdapter({ [ID]: loginObject(ID, 'iobroker', 's3cret') });
        assert.deepStrictEqual(await readDbLogin(adapter, ID), { user: 'iobroker', password: 's3cret' });
    });

    it('an empty password stays empty', async function () {
        const obj = loginObject(ID, 'root', '');
        obj.native.password = '';
        const adapter = fakeAdapter({ [ID]: obj });
        assert.deepStrictEqual(await readDbLogin(adapter, ID), { user: 'root', password: '' });
    });

    it('a missing credential, a foreign ID and an API key are refused', async function () {
        const adapter = fakeAdapter({
            'system.credentials.anthropic': {
                _id: 'system.credentials.anthropic',
                type: 'config',
                common: { name: 'Anthropic' },
                native: { type: 'ai', version: 1, encryptedFields: ['key'], key: 'enc:sk-123' },
            },
        });
        await assert.rejects(readDbLogin(adapter, ID), /not found/);
        await assert.rejects(readDbLogin(adapter, 'system.adapter.admin.0'), /must start with/);
        await assert.rejects(readDbLogin(adapter, 'system.credentials.anthropic'), /is not a login/);
        assert.throws(() => toDbLogin({ id: 'x', values: { accessKeyId: 'a', region: 'b' } }), /is not a login/);
    });

    it('a changed login calls back once per change, an unchanged one or a deleted credential does not', async function () {
        const adapter = fakeAdapter({});
        let changes = 0;
        const unwatch = await watchDbLogin(adapter, ID, { user: 'iobroker', password: 's3cret' }, () => changes++);
        assert.deepStrictEqual(adapter.subscribed, [ID]);

        // another object, and the same login written again
        adapter.emit('objectChange', 'system.credentials.other', loginObject('system.credentials.other', 'a', 'b'));
        adapter.emit('objectChange', ID, loginObject(ID, 'iobroker', 's3cret'));
        assert.strictEqual(changes, 0);

        adapter.emit('objectChange', ID, loginObject(ID, 'iobroker', 'new'));
        assert.strictEqual(changes, 1);

        adapter.emit('objectChange', ID, null);
        assert.strictEqual(changes, 1);
        assert.ok(adapter.logs.some(line => line.startsWith('warn:') && line.includes('was deleted')));

        await unwatch();
        assert.deepStrictEqual(adapter.subscribed, []);
        adapter.emit('objectChange', ID, loginObject(ID, 'other', 'other'));
        assert.strictEqual(changes, 1);
    });

    it('a credential that could not be read at start calls back as soon as it is a login', async function () {
        const adapter = fakeAdapter({});
        let changes = 0;
        await watchDbLogin(adapter, ID, null, () => changes++);
        adapter.emit('objectChange', ID, loginObject(ID, 'iobroker', 's3cret'));
        assert.strictEqual(changes, 1);
    });
});
