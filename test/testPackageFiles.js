const path = require('node:path');
const { retryServerErrors } = require('./lib/retryDownloads');
const { tests } = require('@iobroker/testing');

// The tests download the JSON schemas from GitHub, and every CI job does so at the same time. An occasional
// "503" there failed the whole run, although nothing was wrong with the package files.
retryServerErrors(require(require.resolve('axios', { paths: [path.dirname(require.resolve('@iobroker/testing'))] })));

tests.packageFiles(process.cwd());
