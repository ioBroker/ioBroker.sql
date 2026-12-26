const assert = require('node:assert');
const http = require('node:http');
const path = require('node:path');
const { retryServerErrors } = require('./lib/retryDownloads');

const { default: axios } = require(
    require.resolve('axios', { paths: [path.dirname(require.resolve('@iobroker/testing'))] }),
);

describe('Test the downloads of the package file tests', function () {
    let server;
    let requests;
    let answers;
    let client;

    beforeEach(async function () {
        requests = 0;
        server = http.createServer((_req, res) => {
            res.statusCode = answers[Math.min(requests++, answers.length - 1)];
            res.end('{"ok":true}');
        });
        await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
        client = axios.create({ baseURL: `http://127.0.0.1:${server.address().port}`, proxy: false });
        retryServerErrors(client, [1, 1, 1]);
    });
    afterEach(() => new Promise(resolve => server.close(resolve)));

    it('are repeated after an error of the server', async function () {
        answers = [503, 429, 200];
        assert.deepStrictEqual((await client.get('/schema.json')).data, { ok: true });
        assert.strictEqual(requests, 3);
    });

    it('fail when the server does not recover', async function () {
        answers = [503];
        await assert.rejects(client.get('/schema.json'), /503/);
        assert.strictEqual(requests, 4);
    });

    it('are not repeated when the file does not exist', async function () {
        answers = [404];
        await assert.rejects(client.get('/schema.json'), /404/);
        assert.strictEqual(requests, 1);
    });
});
