const { mkdtempSync, rmSync } = require('node:fs');
const { tmpdir } = require('node:os');
const { join } = require('node:path');
const { register } = require('./lib/redundancyTakeover');

// Not named testSQLite*, so that it runs with the unit tests: it needs no js-controller
let dir;
register('SQLite', () => {
    try {
        require('sqlite3');
    } catch {
        return null; // an optional dependency
    }
    dir = mkdtempSync(join(tmpdir(), 'sql-pair-'));
    return { dbtype: 'sqlite', fileName: join(dir, 'sqlite.db').replace(/\\/g, '/') };
});
after(() => dir && rmSync(dir, { recursive: true, force: true }));
