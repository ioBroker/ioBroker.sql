const { register } = require('./lib/redundancyTakeover');

// a database of its own: the other tests count the values in theirs
register('MySQL', () => ({
    dbtype: 'mysql',
    host: '127.0.0.1',
    user: process.env.SQL_USER || 'root',
    password: process.env.SQL_PASS || 'root',
    dbname: 'iobroker_pair',
    maxConnections: 100,
}));
