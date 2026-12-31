const { register } = require('./lib/redundancyTakeover');

// a database of its own: the other tests count the values in theirs
register('MSSQL', () => ({
    dbtype: 'mssql',
    host: '127.0.0.1',
    user: process.env.SQL_USER || 'sa',
    password: process.env.SQL_PASS || 'Password12!',
    dbname: 'iobroker_pair',
    maxConnections: 100,
}));
