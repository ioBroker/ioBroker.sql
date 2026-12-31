const { register } = require('./lib/redundancyTakeover');

// a database of its own: the other tests count the values in theirs
register('PostgreSQL', () => ({
    dbtype: 'postgresql',
    host: '127.0.0.1',
    user: process.env.SQL_USER || 'postgres',
    password: process.env.SQL_PASS || 'postgres',
    dbname: 'iobroker_pair',
    maxConnections: 100,
}));
