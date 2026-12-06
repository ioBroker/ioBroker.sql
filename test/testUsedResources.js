const assert = require('node:assert');
const { dockerTcpPorts, registerTcpPorts } = require('../build/lib/usedResources');

/** An adapter with the functions of js-controller 8, which records the registrations and the warnings */
function fakeAdapter({ feature = true, refuse = false, withApi = true } = {}) {
    const adapter = {
        registered: [],
        warnings: [],
        log: { warn: message => adapter.warnings.push(message) },
    };
    if (withApi) {
        adapter.supportsFeature = name => feature && name === 'CONTROLLER_USED_RESOURCES';
        adapter.registerUsedResource = async (type, data) => {
            if (refuse) {
                throw new Error('refused');
            }
            adapter.registered.push({ type, data });
        };
    }
    return adapter;
}

describe('Used resources', function () {
    it('lists no port without containers: the database server is only connected to', function () {
        assert.deepStrictEqual(
            dockerTcpPorts({ dockerMysql: { enabled: false }, dockerPhpMyAdmin: { enabled: false } }),
            [],
        );
        // an instance upgraded from 3.x has no docker settings at all
        assert.deepStrictEqual(dockerTcpPorts({}), []);
    });

    it('lists the ports of the enabled containers with the defaults of docker-compose.yaml', function () {
        assert.deepStrictEqual(
            dockerTcpPorts({ dockerMysql: { enabled: true }, dockerPhpMyAdmin: { enabled: true } }),
            [
                { port: 3306, bind: '127.0.0.1' },
                { port: 8080, bind: '127.0.0.1' },
            ],
        );
        assert.deepStrictEqual(
            dockerTcpPorts({
                dockerMysql: { enabled: true, port: '3307', bind: '0.0.0.0' },
                dockerPhpMyAdmin: { enabled: false, port: 8081 },
            }),
            [{ port: 3307, bind: '0.0.0.0' }],
        );
    });

    it('registers every port', async function () {
        const adapter = fakeAdapter();
        const ports = [
            { port: 3306, bind: '127.0.0.1' },
            { port: 8080, bind: '127.0.0.1' },
        ];
        assert.strictEqual(await registerTcpPorts(adapter, ports), 2);
        assert.deepStrictEqual(
            adapter.registered,
            ports.map(data => ({ type: 'tcpPort', data })),
        );
    });

    it('registers nothing with a js-controller older than 8 or without the registry', async function () {
        for (const options of [{ withApi: false }, { feature: false }]) {
            const adapter = fakeAdapter(options);
            assert.strictEqual(await registerTcpPorts(adapter, [{ port: 3306 }]), 0);
            assert.deepStrictEqual(adapter.registered, []);
        }
    });

    it('only warns if js-controller refuses a port', async function () {
        const adapter = fakeAdapter({ refuse: true });
        assert.strictEqual(await registerTcpPorts(adapter, [{ port: 3306 }]), 0);
        assert.strictEqual(adapter.warnings.length, 1);
    });
});
