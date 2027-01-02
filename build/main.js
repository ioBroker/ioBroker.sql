"use strict";
var __createBinding = (this && this.__createBinding) || (Object.create ? (function(o, m, k, k2) {
    if (k2 === undefined) k2 = k;
    var desc = Object.getOwnPropertyDescriptor(m, k);
    if (!desc || ("get" in desc ? !m.__esModule : desc.writable || desc.configurable)) {
      desc = { enumerable: true, get: function() { return m[k]; } };
    }
    Object.defineProperty(o, k2, desc);
}) : (function(o, m, k, k2) {
    if (k2 === undefined) k2 = k;
    o[k2] = m[k];
}));
var __setModuleDefault = (this && this.__setModuleDefault) || (Object.create ? (function(o, v) {
    Object.defineProperty(o, "default", { enumerable: true, value: v });
}) : function(o, v) {
    o["default"] = v;
});
var __importStar = (this && this.__importStar) || (function () {
    var ownKeys = function(o) {
        ownKeys = Object.getOwnPropertyNames || function (o) {
            var ar = [];
            for (var k in o) if (Object.prototype.hasOwnProperty.call(o, k)) ar[ar.length] = k;
            return ar;
        };
        return ownKeys(o);
    };
    return function (mod) {
        if (mod && mod.__esModule) return mod;
        var result = {};
        if (mod != null) for (var k = ownKeys(mod), i = 0; i < k.length; i++) if (k[i] !== "default") __createBinding(result, mod, k[i]);
        __setModuleDefault(result, mod);
        return result;
    };
})();
Object.defineProperty(exports, "__esModule", { value: true });
exports.SqlAdapter = void 0;
const adapter_core_1 = require("@iobroker/adapter-core"); // Get common adapter utils
const aggregate_1 = require("@iobroker/aggregate");
const node_fs_1 = require("node:fs");
const node_path_1 = require("node:path");
const MSSQL = __importStar(require("./lib/mssql"));
const MySQL = __importStar(require("./lib/mysql"));
const PostgreSQL = __importStar(require("./lib/postgresql"));
const SQLite = __importStar(require("./lib/sqlite"));
const mssql_client_1 = require("./lib/mssql-client");
const mysql_client_1 = require("./lib/mysql-client");
const connection_options_1 = require("./lib/connection-options");
const optional_drivers_1 = require("./lib/optional-drivers");
const messages_1 = require("./lib/messages");
const values_1 = require("./lib/values");
const password_1 = require("./lib/password");
const credentials_1 = require("./lib/credentials");
const names_1 = require("./lib/names");
const usedResources_1 = require("./lib/usedResources");
const redundancy_1 = require("./lib/redundancy");
const recordStore_1 = require("./lib/recordStore");
const networkDrive_1 = require("./lib/networkDrive");
const statement_1 = require("./lib/statement");
const sql_string_1 = require("./lib/sql-string");
const statistics_1 = require("./lib/statistics");
const postgresql_client_1 = require("./lib/postgresql-client");
const sqlite3_client_1 = require("./lib/sqlite3-client");
const errors_1 = require("./lib/errors");
const help_1 = require("./lib/help");
const health_1 = require("./lib/health");
const standardHistory_1 = require("./lib/standardHistory");
const write_buffer_1 = require("./lib/write-buffer");
const SQLFuncs = {
    mssql: {
        init: MSSQL.init,
        destroy: MSSQL.destroy,
        getFirstTs: MSSQL.getFirstTs,
        getIdCounts: MSSQL.getIdCounts,
        deleteDatapoint: MSSQL.deleteDatapoint,
        getTableSize: MSSQL.getTableSize,
        insert: MSSQL.insert,
        retention: MSSQL.retention,
        getLastTimestamps: MSSQL.getLastTimestamps,
        getIdSelect: MSSQL.getIdSelect,
        getIdInsert: MSSQL.getIdInsert,
        getIdUpdate: MSSQL.getIdUpdate,
        getFromSelect: MSSQL.getFromSelect,
        getFromInsert: MSSQL.getFromInsert,
        getCounterDiff: MSSQL.getCounterDiff,
        getHistory: MSSQL.getHistory,
        deleteFromTable: MSSQL.deleteFromTable,
        deleteMarkers: MSSQL.deleteMarkers,
        getCounterRows: MSSQL.getCounterRows,
        update: MSSQL.update,
        getRawEntries: MSSQL.getRawEntries,
        getRawEntriesCount: MSSQL.getRawEntriesCount,
    },
    mysql: {
        init: MySQL.init,
        destroy: MySQL.destroy,
        getFirstTs: MySQL.getFirstTs,
        getIdCounts: MySQL.getIdCounts,
        deleteDatapoint: MySQL.deleteDatapoint,
        getTableSize: MySQL.getTableSize,
        insert: MySQL.insert,
        retention: MySQL.retention,
        getLastTimestamps: MySQL.getLastTimestamps,
        getIdSelect: MySQL.getIdSelect,
        getIdInsert: MySQL.getIdInsert,
        getIdUpdate: MySQL.getIdUpdate,
        getFromSelect: MySQL.getFromSelect,
        getFromInsert: MySQL.getFromInsert,
        getCounterDiff: MySQL.getCounterDiff,
        getHistory: MySQL.getHistory,
        deleteFromTable: MySQL.deleteFromTable,
        deleteMarkers: MySQL.deleteMarkers,
        getCounterRows: MySQL.getCounterRows,
        update: MySQL.update,
        getRawEntries: MySQL.getRawEntries,
        getRawEntriesCount: MySQL.getRawEntriesCount,
    },
    postgresql: {
        init: PostgreSQL.init,
        destroy: PostgreSQL.destroy,
        getFirstTs: PostgreSQL.getFirstTs,
        getIdCounts: PostgreSQL.getIdCounts,
        deleteDatapoint: PostgreSQL.deleteDatapoint,
        getTableSize: PostgreSQL.getTableSize,
        insert: PostgreSQL.insert,
        retention: PostgreSQL.retention,
        getLastTimestamps: PostgreSQL.getLastTimestamps,
        getIdSelect: PostgreSQL.getIdSelect,
        getIdInsert: PostgreSQL.getIdInsert,
        getIdUpdate: PostgreSQL.getIdUpdate,
        getFromSelect: PostgreSQL.getFromSelect,
        getFromInsert: PostgreSQL.getFromInsert,
        getCounterDiff: PostgreSQL.getCounterDiff,
        getHistory: PostgreSQL.getHistory,
        getAggregatedHistory: PostgreSQL.getAggregatedHistory,
        deleteFromTable: PostgreSQL.deleteFromTable,
        deleteMarkers: PostgreSQL.deleteMarkers,
        getCounterRows: PostgreSQL.getCounterRows,
        update: PostgreSQL.update,
        getRawEntries: PostgreSQL.getRawEntries,
        getRawEntriesCount: PostgreSQL.getRawEntriesCount,
    },
    sqlite: {
        init: SQLite.init,
        destroy: SQLite.destroy,
        getFirstTs: SQLite.getFirstTs,
        getIdCounts: SQLite.getIdCounts,
        deleteDatapoint: SQLite.deleteDatapoint,
        getTableSize: SQLite.getTableSize,
        insert: SQLite.insert,
        retention: SQLite.retention,
        getLastTimestamps: SQLite.getLastTimestamps,
        getIdSelect: SQLite.getIdSelect,
        getIdInsert: SQLite.getIdInsert,
        getIdUpdate: SQLite.getIdUpdate,
        getFromSelect: SQLite.getFromSelect,
        getFromInsert: SQLite.getFromInsert,
        getCounterDiff: SQLite.getCounterDiff,
        getHistory: SQLite.getHistory,
        deleteFromTable: SQLite.deleteFromTable,
        deleteMarkers: SQLite.deleteMarkers,
        getCounterRows: SQLite.getCounterRows,
        update: SQLite.update,
        getRawEntries: SQLite.getRawEntries,
        getRawEntriesCount: SQLite.getRawEntriesCount,
    },
};
const clients = {
    postgresql: { multiRequests: true },
    mysql: { multiRequests: true },
    sqlite: { multiRequests: false },
    mssql: { multiRequests: true },
};
const types = {
    number: 0,
    string: 1,
    boolean: 2,
    object: 1,
};
const dbNames = ['ts_number', 'ts_string', 'ts_bool'];
const storageTypes = ['Number', 'String', 'Boolean'];
function isEqual(a, b) {
    //console.log('Compare ' + JSON.stringify(a) + ' with ' +  JSON.stringify(b));
    // Create arrays of property names
    if (a === null || a === undefined || b === null || b === undefined) {
        return a === b;
    }
    const aProps = Object.getOwnPropertyNames(a);
    const bProps = Object.getOwnPropertyNames(b);
    // If the number of properties is different,
    // objects are not equivalent
    if (aProps.length !== bProps.length) {
        //console.log('num props different: ' + JSON.stringify(aProps) + ' / ' + JSON.stringify(bProps));
        return false;
    }
    for (let i = 0; i < aProps.length; i++) {
        const propName = aProps[i];
        if (typeof a[propName] !== typeof b[propName]) {
            //console.log('type props ' + propName + ' different');
            return false;
        }
        else if (typeof a[propName] === 'object') {
            if (!isEqual(a[propName], b[propName])) {
                return false;
            }
        }
        else {
            // If values of same property are not equal,
            // objects are not equivalent
            if (a[propName] !== b[propName]) {
                //console.log('props ' + propName + ' different');
                return false;
            }
        }
    }
    // If we made it this far, objects
    // are considered equivalent
    return true;
}
/** Every time series table the statistics and the cleanup have to look at */
const STAT_TABLES = ['ts_number', 'ts_string', 'ts_bool', 'ts_counter'];
const MAX_TASKS = 100;
/** Sender of the messages the other host of a redundant pair has got. Nobody waits for an answer */
const OTHER_HOST = 'otherHost';
/** Settings that say which database is used. If one of them is different on both hosts, each one has its own database */
const DATABASE_SETTINGS = ['host', 'port', 'socketPath', 'dbname'];
/** How often all buffered values are written, ms */
const STORE_INTERVAL = 10 * 60_000;
/** Milliseconds a pooled connection may be idle before it is replaced (`max_age` of the pool) */
const POOL_MAX_IDLE_AGE = 60_000;
/**
 * Connections the inserts use at most at the same time (or `maxConnections`, if lower). The flush of
 * all buffers (every 10 minutes and on stop) starts one insert per datapoint; with the default of 100
 * connections it opened up to 100 connections at once, and the pool closed all but two right after.
 * Hosted databases often allow fewer connections per user ("Too many connections"). The other inserts
 * wait and get a returned connection directly (#587).
 */
const INSERT_CONNECTIONS = 10;
/**
 * Milliseconds after a failed connect in which no new connect is tried: the writes in between keep
 * their rows for the next write at once, instead of every value starting a connect and waiting for
 * its timeout while the database is down (#587).
 */
const UNREACHABLE_RETRY_DELAY = 5_000;
/** Code of the error a borrow fails with while the database is known to be unreachable */
const DB_UNREACHABLE = 'IOB_DB_UNREACHABLE';
/** Milliseconds between two warnings about values kept while the database is not reachable */
const KEPT_LOG_INTERVAL = 60_000;
/**
 * Maximal number of rows one `getRawEntries` call may return. An export of the data browser reads with
 * this page size, and 5000 rows of numbers are still well below 1 MB as a message
 */
const MAX_RAW_ENTRIES = 5000;
/** How often an unchanged connection error is repeated as error in the log */
const REPEATED_ERROR_INTERVAL = 3_600_000;
/** Rows per batch when an aggregated PostgreSQL read is streamed instead of buffered */
const STREAM_BATCH_SIZE = 2000;
/** How long `aggregate` and `lastChange` wait for the answer of the own `getHistory` */
const STANDARD_TIMEOUT = 120_000;
/** Aggregates that PostgreSQL prepares when "pgAggregateInDatabase" is set */
const DB_AGGREGATES = ['min', 'max', 'minmax', 'average', 'total'];
/**
 * How many runs are remembered per datapoint: the current one and one more, so that late values and
 * live values do not make each other forget which timestamps are taken
 */
const MAX_TS_RUNS = 2;
/**
 * Find a free timestamp for a value. (id, ts) is the primary key, and the INSERT ignores a conflict, so
 * a value with a timestamp that is already taken would be dropped without a message. Such a value is
 * moved behind the run it falls into: last + 1, last + 2, ... Any other value keeps its timestamp, also
 * one that is older than the last value.
 *
 * @param runs the last runs of the datapoint, the most recently used one at the end; is modified
 * @param ts timestamp of the value
 * @returns the timestamp to store
 */
function uniqueTs(runs, ts) {
    let run;
    // behind one run can be the start of the other one
    for (let hit = findRun(runs, ts); hit; hit = findRun(runs, ts)) {
        run = hit;
        ts = run.end + 1;
    }
    if (run) {
        run.end = ts;
        runs.splice(runs.indexOf(run), 1);
    }
    runs.push(run || { start: ts, end: ts });
    if (runs.length > MAX_TS_RUNS) {
        runs.shift();
    }
    return ts;
}
function findRun(runs, ts) {
    return runs.find(run => ts >= run.start && ts <= run.end);
}
function sortByTs(a, b) {
    const aTs = a.ts;
    const bTs = b.ts;
    return aTs < bTs ? -1 : aTs > bTs ? 1 : 0;
}
class SqlAdapter extends adapter_core_1.Adapter {
    sqlDPs = {};
    from = {};
    tasks = [];
    tasksReadType = [];
    tasksStart = [];
    isFromRunning = {};
    aliasMap = {};
    /**
     * What this host has remembered as the slave of a redundant pair, per datapoint, until it is stored. New changes
     * come to its end
     */
    #remembered = new Map();
    /** Each host of the redundant pair has a database of its own, and also the slave writes into it */
    #isOwnDatabase = false;
    /** The database was empty at the start, null as long as it is not known */
    #isNewDatabase = null;
    /** Set while the remembered changes are being stored */
    #storingRemembered = null;
    finished = false;
    sqlConnected = null;
    multiRequests = true;
    /** The driver cannot stream (pg-native, or pg-cursor not installed): read buffered without trying again */
    streamingUnavailable = false;
    subscribeAll = false;
    clientPool = null;
    reconnectTimeout = null;
    dpOverviewTimeout = null;
    bufferChecker = null;
    /** Writes the buffers of all datapoints every `pgWriteWindow` ms (#516) */
    #writeWindowTimer = null;
    /** The transaction of the last write window is still running */
    #windowWriting = false;
    activeConnections = 0;
    poolBorrowGuard = []; // required until https://github.com/intellinote/sql-client/issues/7 is fixed
    /** Borrow/return of every connection on debug level; the texts are only built when debug is on. */
    get logConnectionUsage() {
        return this.#isDebug();
    }
    postgresDbCreated = false;
    lockTasks = false;
    sqlFuncs = null;
    /** Last connection error already written to the log, to not repeat it on every reconnect attempt */
    lastConnectionError = null;
    lastConnectionErrorTs = 0;
    connectionErrorCount = 0;
    /** consecutive pool-borrow failures; at 5 info.connection turns false instead of staying true forever (#374) */
    consecutiveBorrowFailures = 0;
    constructor(options = {}) {
        super({
            ...options,
            name: 'sql',
            ready: async () => {
                await this.#prepareForPair();
                await this.main();
            },
            message: (obj) => this.processMessage(obj),
            stateChange: (id, state) => {
                id = this.aliasMap[id] || id;
                const remembered = this.#remembered.get(id);
                if (remembered) {
                    // the ones before have to be stored first
                    if (state) {
                        remembered.states.push(state);
                    }
                    return;
                }
                this.pushHistory(id, state);
            },
            objectChange: (id, obj) => {
                let tmpState;
                const now = Date.now();
                const formerAliasId = this.aliasMap[id] || id;
                if (obj?.common?.custom?.[this.namespace] &&
                    typeof obj.common.custom[this.namespace] === 'object' &&
                    obj.common.custom[this.namespace].enabled) {
                    const realId = id;
                    let checkForRemove = true;
                    if (obj.common.custom?.[this.namespace]?.aliasId) {
                        if (obj.common.custom[this.namespace].aliasId !== id) {
                            this.aliasMap[id] = obj.common.custom[this.namespace].aliasId;
                            this.log.debug(`Registered Alias: ${id} --> ${this.aliasMap[id]}`);
                            id = this.aliasMap[id];
                            checkForRemove = false;
                        }
                        else {
                            this.log.warn(`Ignoring Alias-ID because identical to ID for ${id}`);
                            obj.common.custom[this.namespace].aliasId = '';
                        }
                    }
                    if (checkForRemove && this.aliasMap[id]) {
                        this.log.debug(`Removed Alias: ${id} !-> ${this.aliasMap[id]}`);
                        delete this.aliasMap[id];
                    }
                    if (!this.sqlDPs[formerAliasId]?.config && !this.subscribeAll) {
                        // un-subscribe
                        for (const _id in this.sqlDPs) {
                            if (Object.prototype.hasOwnProperty.call(this.sqlDPs, _id) &&
                                Object.prototype.hasOwnProperty.call(this.sqlDPs, this.sqlDPs[_id].realId)) {
                                this.unsubscribeForeignStates(this.sqlDPs[_id].realId);
                            }
                        }
                        this.subscribeAll = true;
                        this.subscribeForeignStates('*');
                    }
                    if (this.sqlDPs[id] && this.sqlDPs[id].index === undefined) {
                        this.getId(id, this.sqlDPs[id].dbType, () => this.reInit(id, realId, formerAliasId, obj));
                    }
                    else {
                        this.reInit(id, realId, formerAliasId, obj);
                    }
                }
                else {
                    if (this.aliasMap[id]) {
                        this.log.debug(`Removed Alias: ${id} !-> ${this.aliasMap[id]}`);
                        delete this.aliasMap[id];
                    }
                    // the entry is stored under the alias ID, not under the real ID of the object
                    id = formerAliasId;
                    const sqlDP = this.sqlDPs[id];
                    if (sqlDP?.config) {
                        this.log.info(`disabled logging of ${id}`);
                        if (sqlDP.relogTimeout) {
                            clearTimeout(sqlDP.relogTimeout);
                            sqlDP.relogTimeout = null;
                        }
                        if (sqlDP.timeout) {
                            clearTimeout(sqlDP.timeout);
                            sqlDP.timeout = null;
                        }
                        if (sqlDP.state) {
                            tmpState = { ...sqlDP.state };
                        }
                        const state = sqlDP.state ? tmpState || null : null;
                        if (sqlDP.config) {
                            sqlDP.config.enabled = false;
                            if (sqlDP.skipped && !sqlDP.config.disableSkippedValueLogging) {
                                this.pushValueIntoDB(id, sqlDP.skipped, false, true);
                                sqlDP.skipped = null;
                            }
                            if (this.config.writeNulls) {
                                const nullValue = {
                                    val: null,
                                    ts: now,
                                    lc: now,
                                    q: 0x40,
                                    from: `system.adapter.${this.namespace}`,
                                    ack: true,
                                };
                                if (sqlDP.config.changesOnly && state && state.val !== null) {
                                    ((_id, _state, _nullValue) => {
                                        _state.ts = now;
                                        _state.from = `system.adapter.${this.namespace}`;
                                        nullValue.ts += 4;
                                        nullValue.lc += 4; // because of MS SQL
                                        this.log.debug(`Write 1/2 "${_state.val}" _id: ${_id}`);
                                        this.pushValueIntoDB(_id, _state, false, true, () => {
                                            // terminate values with null to indicate adapter stop. timestamp + 1
                                            this.log.debug(`Write 2/2 "null" _id: ${_id}`);
                                            this.pushValueIntoDB(_id, _nullValue, false, false, () => delete this.sqlDPs[id]);
                                        });
                                    })(id, state, nullValue);
                                }
                                else {
                                    // terminate values with null to indicate adapter stop. timestamp + 1
                                    this.log.debug(`Write 0 NULL _id: ${id}`);
                                    this.pushValueIntoDB(id, nullValue, false, false, () => delete this.sqlDPs[id]);
                                }
                            }
                            else {
                                this.storeCached(id, () => delete this.sqlDPs[id]);
                            }
                        }
                        else {
                            delete this.sqlDPs[id];
                        }
                    }
                }
            },
            unload: (callback) => {
                void this.#waitForRemembered().then(() => this.finish(callback));
            },
        });
        const answer = this.sendTo?.bind(this);
        this.sendTo = ((to, ...args) => to === OTHER_HOST ? undefined : answer(to, ...args));
    }
    /**
     * Whether debug lines are written at all. A template string passed to `log.debug()` is built before the
     * call, also when the level is `info`; on the paths that run for every value, check this first.
     */
    #isDebug() {
        return this.log.level === 'debug' || this.log.level === 'silly';
    }
    /**
     * Log a statement on debug level.
     *
     * Only built when debug is on: a batch carries up to 3000 bound values, and turning them into text
     * for every write would cost CPU even when nothing is logged.
     *
     * @param statement plain SQL or SQL with values
     */
    #debugStatement(statement) {
        if (this.#isDebug()) {
            this.log.debug((0, statement_1.statementToString)(statement));
        }
    }
    /**
     * Borrow a connection, at most `limit` at the same time; beyond that the callback waits for a
     * returned connection.
     *
     * After a failed connect the database counts as unreachable: for {@link UNREACHABLE_RETRY_DELAY}
     * every borrow fails at once with the error code {@link DB_UNREACHABLE}, then one borrow at a time
     * checks whether the server is back.
     *
     * @param callback gets the connection, or the error
     * @param limit connections at the same time, `maxConnections` by default
     */
    borrowClientFromPool(callback, limit = this.config.maxConnections) {
        if (!this.clientPool) {
            this.setConnected(false);
            return callback(new Error('No database connection'));
        }
        let probe = false;
        if (this.#unreachable) {
            if (this.#probing || Date.now() - this.#unreachable.since < UNREACHABLE_RETRY_DELAY) {
                return callback(this.#unreachableError());
            }
            // this borrow checks whether the server is back, the others fail at once until it is done
            this.#probing = probe = true;
        }
        if (this.activeConnections >= limit) {
            if (this.logConnectionUsage) {
                this.log.debug(`Borrow connection not possible: ${this.activeConnections} >= ${limit} - Store for Later`);
            }
            if (probe) {
                // the connections in use may be connects that are still waiting for their timeout
                this.#probing = false;
                return callback(this.#unreachableError());
            }
            this.poolBorrowGuard.push(callback);
            return;
        }
        this.activeConnections++;
        if (this.logConnectionUsage) {
            this.log.debug(`Borrow connection from pool: ${this.activeConnections} now`);
        }
        this.clientPool.borrow((err, client) => {
            if (probe) {
                this.#probing = false;
            }
            if (!err && client) {
                // Log connection-level driver errors (ECONNRESET, PROTOCOL_CONNECTION_LOST). The
                // crash safety itself does not depend on this listener: SQLClient handles the
                // driver's `error` event and only re-emits when someone is listening, and the pool
                // drops the flagged client on the next borrow. This just makes the reconnect
                // visible in the log.
                if (client.on && client.listenerCount && !client.listenerCount('error')) {
                    client.on('error', (err) => {
                        // An idle connection in the pool that the server closed (e.g. after `wait_timeout`)
                        // is simply replaced on the next borrow - nothing was lost, so no warning.
                        if (client.borrowed_at) {
                            this.log.warn(`SQL connection lost, will reconnect: ${(0, errors_1.formatError)(err)}`);
                        }
                        else {
                            this.log.debug(`Idle SQL connection closed by the server: ${(0, errors_1.formatError)(err)}`);
                        }
                    });
                }
                if (this.#unreachable) {
                    this.#unreachable = null;
                    this.resetConnectionError();
                }
                // A real, working connection was handed out - this, not the mere existence of a pool
                // object, is what info.connection reports (#374).
                this.consecutiveBorrowFailures = 0;
                this.setConnected(true);
            }
            else if (!client) {
                this.activeConnections--;
                // Repeated borrow failures (e.g. connect ETIMEDOUT while the server is down) mean the
                // database is effectively unreachable; previously info.connection stayed true forever.
                if (++this.consecutiveBorrowFailures >= 5) {
                    this.setConnected(false);
                }
                const error = err || new Error('No client');
                this.#unreachable = { since: Date.now(), error };
                // The callbacks waiting for a connection were only served by a returned working
                // connection, so after a failed connect they waited until the server was back and the
                // next write returned one: their rows stayed in memory outside the limits of
                // #keepForRetry, and the stop waited for them until the stopTimeout. They would fail
                // the same way now.
                this.#failWaiters();
            }
            callback(err, client);
        });
    }
    /** Set after a failed connect, cleared by the next connection that works */
    #unreachable = null;
    /** Whether a borrow is checking if the unreachable server is back */
    #probing = false;
    /** The error of a borrow while the database is known to be unreachable */
    #unreachableError() {
        const cause = this.#unreachable?.error;
        return Object.assign(new Error(`Database not reachable${cause ? `: ${(0, errors_1.formatError)(cause)}` : ''}`, { cause }), {
            code: DB_UNREACHABLE,
        });
    }
    /** Fail every callback that waits for a connection; there will be none to hand them */
    #failWaiters() {
        if (!this.poolBorrowGuard.length) {
            return;
        }
        const waiters = this.poolBorrowGuard;
        this.poolBorrowGuard = [];
        const error = this.clientPool ? this.#unreachableError() : new Error('No database connection');
        for (const waiter of waiters) {
            waiter(error);
        }
    }
    returnClientToPool(client) {
        if (client) {
            this.activeConnections--;
        }
        if (this.logConnectionUsage) {
            this.log.debug(`Return connection to pool: ${this.activeConnections} now`);
        }
        if (this.clientPool && client) {
            if (this.poolBorrowGuard.length && client.isBroken()) {
                // A broken client must not go to the waiter directly: it would fail its statements
                // too, and every further waiter after it. Give it back to the pool, which drops it on
                // the next borrow, and borrow a fresh connection for the waiter instead.
                try {
                    this.clientPool.return(client);
                }
                catch {
                    // Ignore
                }
                this.borrowClientFromPool(this.poolBorrowGuard.shift());
            }
            else if (this.poolBorrowGuard.length) {
                this.activeConnections++;
                if (this.logConnectionUsage) {
                    this.log.debug(`Borrow returned connection directly: ${this.activeConnections} now`);
                }
                const callback = this.poolBorrowGuard.shift();
                callback(null, client);
            }
            else {
                try {
                    this.clientPool.return(client);
                }
                catch {
                    // Ignore
                }
            }
        }
        else if (client) {
            // the pool was closed while this connection was in use: nobody else closes it
            client.disconnect();
        }
    }
    normalizeCustomConfig(customConfig) {
        // maxLength
        if (!customConfig.maxLength && customConfig.maxLength !== '0' && customConfig.maxLength !== 0) {
            customConfig.maxLength = this.config.maxLength || 0;
        }
        else {
            customConfig.maxLength = parseInt(customConfig.maxLength, 10);
        }
        // retention
        if (customConfig.retention || customConfig.retention === 0) {
            customConfig.retention = parseInt(customConfig.retention, 10) || 0;
        }
        else {
            customConfig.retention = this.config.retention;
        }
        if (customConfig.retention === -1) {
            // customRetentionDuration
            if (customConfig.customRetentionDuration !== undefined &&
                customConfig.customRetentionDuration !== null &&
                customConfig.customRetentionDuration !== '') {
                customConfig.customRetentionDuration =
                    parseInt(customConfig.customRetentionDuration, 10) || 0;
            }
            else {
                customConfig.customRetentionDuration = this.config.customRetentionDuration;
            }
            customConfig.retention = customConfig.customRetentionDuration * 24 * 60 * 60;
        }
        // debounceTime and debounce compatibility handling
        if (!customConfig.blockTime && customConfig.blockTime !== '0' && customConfig.blockTime !== 0) {
            if (!customConfig.debounce && customConfig.debounce !== '0' && customConfig.debounce !== 0) {
                customConfig.blockTime = this.config.blockTime || 0;
            }
            else {
                customConfig.blockTime = parseInt(customConfig.debounce, 10) || 0;
            }
        }
        else {
            customConfig.blockTime = parseInt(customConfig.blockTime, 10) || 0;
        }
        if (!customConfig.debounceTime && customConfig.debounceTime !== '0' && customConfig.debounceTime !== 0) {
            customConfig.debounceTime = this.config.debounceTime || 0;
        }
        else {
            customConfig.debounceTime = parseInt(customConfig.debounceTime, 10) || 0;
        }
        // changesOnly
        customConfig.changesOnly = customConfig.changesOnly === true || customConfig.changesOnly === 'true';
        // ignoreZero
        customConfig.ignoreZero = customConfig.ignoreZero === true || customConfig.ignoreZero === 'true';
        // round
        if (customConfig.round !== null && customConfig.round !== undefined && customConfig.round !== '') {
            customConfig.round = parseInt(customConfig.round, 10);
            if (!isFinite(customConfig.round) || customConfig.round < 0) {
                customConfig.round = this.config.round;
            }
            else {
                customConfig.round = Math.pow(10, parseInt(customConfig.round, 10));
            }
        }
        else {
            customConfig.round = this.config.round;
        }
        // ignoreAboveNumber
        if (customConfig.ignoreAboveNumber !== undefined &&
            customConfig.ignoreAboveNumber !== null &&
            customConfig.ignoreAboveNumber !== '') {
            customConfig.ignoreAboveNumber = (0, values_1.parseLimit)(customConfig.ignoreAboveNumber);
        }
        // ignoreBelowNumber incl. ignoreBelowZero compatibility handling
        if (customConfig.ignoreBelowNumber !== undefined &&
            customConfig.ignoreBelowNumber !== null &&
            customConfig.ignoreBelowNumber !== '') {
            customConfig.ignoreBelowNumber = (0, values_1.parseLimit)(customConfig.ignoreBelowNumber);
        }
        else if (customConfig.ignoreBelowZero === 'true' || customConfig.ignoreBelowZero === true) {
            customConfig.ignoreBelowNumber = 0;
        }
        // disableSkippedValueLogging
        if (customConfig.disableSkippedValueLogging !== undefined &&
            customConfig.disableSkippedValueLogging !== null &&
            customConfig.disableSkippedValueLogging !== '') {
            customConfig.disableSkippedValueLogging =
                customConfig.disableSkippedValueLogging === 'true' || customConfig.disableSkippedValueLogging === true;
        }
        else {
            customConfig.disableSkippedValueLogging = this.config.disableSkippedValueLogging;
        }
        // enableDebugLogs
        if (customConfig.enableDebugLogs !== undefined &&
            customConfig.enableDebugLogs !== null &&
            customConfig.enableDebugLogs !== '') {
            customConfig.enableDebugLogs =
                customConfig.enableDebugLogs === 'true' || customConfig.enableDebugLogs === true;
        }
        else {
            customConfig.enableDebugLogs = this.config.enableDebugLogs;
        }
        // changesRelogInterval
        if (customConfig.changesRelogInterval || customConfig.changesRelogInterval === 0) {
            customConfig.changesRelogInterval = (0, values_1.parseRelogInterval)(customConfig.changesRelogInterval);
        }
        else {
            customConfig.changesRelogInterval = this.config.changesRelogInterval;
        }
        // changesMinDelta
        if (customConfig.changesMinDelta || customConfig.changesMinDelta === 0) {
            customConfig.changesMinDelta = parseFloat(customConfig.changesMinDelta.toString().replace(/,/g, '.')) || 0;
        }
        else {
            customConfig.changesMinDelta = this.config.changesMinDelta;
        }
        // storageType
        if (!customConfig.storageType) {
            customConfig.storageType = false;
        }
        // add one day if retention is too small
        if (customConfig.retention && customConfig.retention <= 604800) {
            customConfig.retention += 86400;
        }
        return customConfig;
    }
    reInit(id, realId, formerAliasId, obj) {
        const customConfig = this.normalizeCustomConfig(obj.common.custom?.[this.namespace]);
        const former = this.sqlDPs[formerAliasId];
        // The detected type replaces the setting "automatic". Comparing with it made every change of the object
        // (name, room, ...) a new configuration: the datapoint started anew, and "changes only" wrote the same
        // value once more.
        const formerConfig = former?.storageTypeDetected ? { ...former.config, storageType: false } : former?.config;
        if (formerConfig && isEqual(customConfig, formerConfig)) {
            if (obj.common.custom?.[this.namespace].enableDebugLogs) {
                this.log.debug(`Object ${id} unchanged. Ignore`);
            }
            return;
        }
        // relogTimeout
        if (this.sqlDPs[formerAliasId] && this.sqlDPs[formerAliasId].relogTimeout) {
            clearTimeout(this.sqlDPs[formerAliasId].relogTimeout);
            this.sqlDPs[formerAliasId].relogTimeout = null;
        }
        const writeNull = !this.sqlDPs[id]?.config;
        if (writeNull) {
            // logged (again) from now on: a write that failed before says nothing about it
            this.#writeFailed.delete(id);
        }
        this.sqlDPs[id] = {
            config: customConfig,
            state: this.sqlDPs[id]?.state || null,
            list: this.sqlDPs[id]?.list || [],
            inFlight: this.sqlDPs[id]?.inFlight || {},
            timeout: this.sqlDPs[id]?.timeout || null,
            tsRuns: this.sqlDPs[id]?.tsRuns,
            lastLogTime: 0,
            relogTimeout: null,
            realId: realId,
            lastCheck: this.sqlDPs[id]?.lastCheck || Date.now() - Math.floor(Math.random() * 21600000 /* 6 hours */), // randomize lastCheck to avoid all datapoints to be checked at same timepoint
        };
        // changesRelogInterval
        if (this.sqlDPs[id].config.changesOnly && this.sqlDPs[id].config.changesRelogInterval > 0) {
            this.sqlDPs[id].relogTimeout = setTimeout((_id) => this.reLogHelper(_id), this.sqlDPs[id].config.changesRelogInterval * 500 * (1 + Math.random()), id);
        }
        if (writeNull && this.config.writeNulls) {
            this.writeNulls(id);
        }
        this.log.info(`enabled logging of ${id}, Alias=${id !== realId}, WriteNulls=${writeNull}`);
    }
    setConnected(isConnected) {
        if (isConnected && this.finished) {
            return; // a connect that was still running when the instance was stopped
        }
        if (this.sqlConnected !== isConnected) {
            this.sqlConnected = isConnected;
            void this.setState('info.connection', this.sqlConnected, true);
        }
    }
    /**
     * Log a connection error without flooding the log.
     *
     * `connect()` retries every 30 seconds, so a database that is simply switched off would otherwise
     * write the very same line 2880 times a day. The first occurrence is logged as error, repetitions of
     * the identical message go to debug, and once an hour a reminder is logged that the database is
     * still unreachable.
     *
     * @param err error to report
     * @param prefix optional text in front of the error message
     */
    logConnectionError(err, prefix) {
        const text = `${prefix ? `${prefix}: ` : ''}${(0, errors_1.formatError)(err)}`;
        const now = Date.now();
        if (text === this.lastConnectionError) {
            this.connectionErrorCount++;
            if (now - this.lastConnectionErrorTs >= REPEATED_ERROR_INTERVAL) {
                this.lastConnectionErrorTs = now;
                this.log.error(`${text} (still failing, ${this.connectionErrorCount} attempts)`);
            }
            else {
                this.log.debug(`${text} (attempt ${this.connectionErrorCount})`);
            }
        }
        else {
            this.lastConnectionError = text;
            this.lastConnectionErrorTs = now;
            this.connectionErrorCount = 1;
            this.log.error(text);
        }
    }
    /** Forget the last connection error, so a new outage is logged again as error */
    resetConnectionError() {
        if (this.connectionErrorCount > 1) {
            this.log.info(`Database is reachable again after ${this.connectionErrorCount} failed attempts`);
        }
        this.lastConnectionError = null;
        this.lastConnectionErrorTs = 0;
        this.connectionErrorCount = 0;
    }
    connect(callback) {
        if (this.finished) {
            // Stopped while a connect was still running. In compact mode the process goes on, and so did the
            // reconnects of the stopped instance.
            return;
        }
        if (this.reconnectTimeout) {
            clearTimeout(this.reconnectTimeout);
            this.reconnectTimeout = null;
        }
        if (!this.clientPool) {
            this.setConnected(false);
            let sqLiteOptions;
            let msSQLOptions;
            let mySQLOptions;
            let postgreSQLOptions;
            const poolOptions = {
                // the connections of a flush are reused by the next inserts instead of being closed and opened
                // again; idle ones are still closed after `max_age`
                max_idle: this.config.dbtype === 'sqlite' ? 1 : Math.min(this.config.maxConnections, INSERT_CONNECTIONS) || 2,
            };
            if (this.config.dbtype !== 'sqlite') {
                // A connection that was idle for a while is opened anew instead of being reused: servers
                // close idle connections themselves (MySQL `wait_timeout`, often 60-300 s on hosted
                // databases), and a write on such a connection fails (#587). 60 s is below the usual values.
                poolOptions.max_age = POOL_MAX_IDLE_AGE;
                // close expired idle connections between borrows too, before the server resets them
                poolOptions.evictionRunInterval = POOL_MAX_IDLE_AGE / 2;
            }
            if (this.config.maxConnections) {
                poolOptions.max_active = this.config.maxConnections + 1; // we use our own Pool limiter logic, so let library have one more to not block us too early
                poolOptions.max_wait = 10000; // hard code for now
                poolOptions.when_exhausted = 'block';
            }
            if (!this.config.dbtype) {
                return this.log.error('DB Type is not defined!');
            }
            if (!clients[this.config.dbtype]) {
                return this.log.error(`Unknown type "${this.config.dbtype}"`);
            }
            if (this.config.dbtype === 'postgresql') {
                postgreSQLOptions = {
                    host: this.config.host,
                    user: this.config.user || '',
                    password: this.config.password || '',
                    port: this.config.port || undefined,
                    database: 'postgres',
                    ssl: this.config.encrypt
                        ? {
                            rejectUnauthorized: !!this.config.rejectUnauthorized,
                        }
                        : undefined,
                };
                if (this.config.pgSynchronousCommitOff) {
                    // Relax commit durability for this adapter's sessions only (sent in the startup
                    // packet, so every pooled connection gets it). Unlike fsync=off this cannot corrupt
                    // the database; a crash of the PostgreSQL server can lose the last few hundred
                    // milliseconds of committed values.
                    postgreSQLOptions.options = '-c synchronous_commit=off';
                }
            }
            else if (this.config.dbtype === 'mssql') {
                msSQLOptions = {
                    server: this.config.host, // needed for MSSQL
                    user: this.config.user || '',
                    password: this.config.password || '',
                    port: this.config.port || undefined,
                    options: {
                        encrypt: !!this.config.encrypt,
                        trustServerCertificate: !this.config.rejectUnauthorized,
                    },
                };
            }
            else if (this.config.dbtype === 'mysql') {
                mySQLOptions = (0, connection_options_1.buildMySQLOptions)(this.config);
            }
            else if (this.config.dbtype === 'sqlite') {
                sqLiteOptions = { fileName: this.getSqlLiteDir(this.config.fileName) };
            }
            if (this.config.dbtype === 'postgresql' &&
                !this.config.doNotCreateDatabase &&
                !this.postgresDbCreated &&
                postgreSQLOptions) {
                // special solution for postgres. Connect first to Db "postgres", create new DB "iobroker" and then connect to "iobroker" DB.
                // connect first to DB postgres and create iobroker DB.
                // With "do not create database" this whole phase is skipped and the adapter connects
                // straight to the configured database: a restricted role or a managed PostgreSQL often
                // has no access to the maintenance DB "postgres" at all (#404, #285).
                this.log.info(`Postgres connection options: ${JSON.stringify({ ...postgreSQLOptions, password: '****' })}`);
                const _client = new postgresql_client_1.PostgreSQLClient(postgreSQLOptions);
                _client.on?.('error', (err) => this.log.warn(`SQL client error: ${(0, errors_1.formatError)(err)}`));
                return _client.connect((err) => {
                    if (err) {
                        this.logConnectionError(err, `Cannot connect to ${this.config.host}`);
                        if (this.reconnectTimeout) {
                            clearTimeout(this.reconnectTimeout);
                        }
                        this.reconnectTimeout = setTimeout(() => {
                            this.reconnectTimeout = null;
                            this.connect(callback);
                        }, 30000);
                        return;
                    }
                    // quoted: unquoted, PostgreSQL folds the name to lower case and refuses `-`
                    const create = `CREATE DATABASE ${(0, sql_string_1.quotePgIdentifier)(this.config.dbname)};`;
                    _client.execute(create, (err) => {
                        _client.disconnect();
                        const typedError = err;
                        if (typedError && typedError.code !== '42P04') {
                            // if error not about yet exists
                            this.postgresDbCreated = false;
                            this.logConnectionError(typedError, `Cannot create database ${this.config.dbname}`);
                            this.reconnectTimeout && clearTimeout(this.reconnectTimeout);
                            this.reconnectTimeout = setTimeout(() => {
                                this.reconnectTimeout = null;
                                this.connect(callback);
                            }, 30000);
                        }
                        else {
                            // remember that DB is created
                            this.postgresDbCreated = true;
                            this.reconnectTimeout && clearTimeout(this.reconnectTimeout);
                            this.reconnectTimeout = setTimeout(() => {
                                this.reconnectTimeout = null;
                                this.connect(callback);
                            }, 100);
                        }
                    });
                });
            }
            if (this.config.dbtype === 'postgresql' && postgreSQLOptions) {
                postgreSQLOptions.database = this.config.dbname;
            }
            try {
                if (this.config.dbtype === 'mssql' && msSQLOptions) {
                    this.clientPool = new mssql_client_1.MSSQLClientPool(poolOptions, msSQLOptions);
                }
                else if (this.config.dbtype === 'mysql' && mySQLOptions) {
                    this.clientPool = new mysql_client_1.MySQL2ClientPool(poolOptions, mySQLOptions, serverMode => {
                        if (!this.#sqlModeLogged) {
                            this.#sqlModeLogged = true;
                            this.log.info(`The MySQL server runs with sql_mode "${serverMode}". NO_BACKSLASH_ESCAPES is removed for the connections of this adapter, because the values are escaped with backslashes.`);
                        }
                    });
                }
                else if (this.config.dbtype === 'sqlite' && sqLiteOptions) {
                    this.clientPool = new sqlite3_client_1.SQLite3ClientPool(poolOptions, sqLiteOptions);
                }
                else if (this.config.dbtype === 'postgresql' && postgreSQLOptions) {
                    this.clientPool = new postgresql_client_1.PostgreSQLClientPool(poolOptions, postgreSQLOptions);
                }
                else {
                    throw new Error('DB connection options not defined');
                }
                return this.clientPool.open(poolOptions, (err) => {
                    this.activeConnections = 0;
                    if (err) {
                        this.clientPool = null;
                        this.#failWaiters();
                        this.setConnected(false);
                        // JSON.stringify(Error) is "{}", and toString() of an AggregateError is just
                        // "AggregateError" - formatError() digs the real reason out of both
                        this.logConnectionError(err);
                        this.reconnectTimeout && clearTimeout(this.reconnectTimeout);
                        this.reconnectTimeout = setTimeout(() => {
                            this.reconnectTimeout = null;
                            this.connect(callback);
                        }, 30000);
                    }
                    else {
                        if (this.reconnectTimeout) {
                            clearTimeout(this.reconnectTimeout);
                        }
                        setImmediate(() => this.connect(callback));
                    }
                });
            }
            catch (ex) {
                this.logConnectionError(ex);
                if (ex.stack) {
                    this.log.debug(ex.stack);
                }
                this.clientPool = null;
                this.#failWaiters();
                this.activeConnections = 0;
                this.setConnected(false);
                this.reconnectTimeout && clearTimeout(this.reconnectTimeout);
                this.reconnectTimeout = setTimeout(() => {
                    this.reconnectTimeout = null;
                    this.connect(callback);
                }, 30000);
                return;
            }
        }
        this.allScripts(this.sqlFuncs.init(this.config.dbname, this.config.doNotCreateDatabase), 0, err => {
            if (this.finished) {
                return;
            }
            if (err) {
                //this.log.error(err);
                this.reconnectTimeout && clearTimeout(this.reconnectTimeout);
                this.reconnectTimeout = setTimeout(() => {
                    this.reconnectTimeout = null;
                    this.connect(callback);
                }, 30000);
            }
            else {
                this.resetConnectionError();
                this.log.info(`Connected to ${this.config.dbtype}`);
                // read all DB IDs and all FROM ids
                this.#readNameColumnTypes(() => this.getAllIds(() => this.getAllFroms(callback)));
            }
        });
    }
    // Find sqlite data directory
    getSqlLiteDir(fileName) {
        fileName ||= 'sqlite.db';
        fileName = fileName.replace(/\\/g, '/');
        if (fileName[0] === '/' || fileName.match(/^\w:\//)) {
            return fileName;
        }
        // normally /opt/iobroker/node_modules/iobroker.js-controller
        // but can be /example/ioBroker.js-controller
        const config = (0, node_path_1.join)((0, adapter_core_1.getAbsoluteDefaultDataDir)(), 'sqlite');
        // create sqlite directory
        if (!(0, node_fs_1.existsSync)(config)) {
            (0, node_fs_1.mkdirSync)(config);
        }
        return (0, node_path_1.normalize)((0, node_path_1.join)(config, fileName));
    }
    async testConnection(msg) {
        if (!msg?.message?.config) {
            // Not a database problem: the request reached us without any settings. The admin builds
            // the payload from a template and drops it silently when the result does not parse, so
            // "invalid config" sent people looking at settings that were fine (#355).
            if (msg.callback) {
                this.sendTo(msg.from, msg.command, { error: 'The test request arrived without a configuration' }, msg.callback);
            }
            return;
        }
        let sqLiteOptions;
        let msSQLOptions;
        let mySQLOptions;
        let postgreSQLOptions;
        const config = msg.message.config;
        config.port = parseInt(config.port, 10) || 0;
        if (config.dockerMysql?.enabled) {
            // The container is started by the docker plugin; only align the connection settings
            this.applyDockerMysqlConfig(config);
        }
        if ((0, credentials_1.usesStoredCredential)(config)) {
            // The request names the host. From anyone but the admin, the adapter would send a stored
            // password to any server a script chooses: a PostgreSQL server may ask for it in plain text.
            if (!msg.from?.startsWith('system.adapter.admin.')) {
                this.sendTo(msg.from, msg.command, { error: 'Only the admin can test a connection with a stored credential' }, msg.callback);
                return;
            }
            try {
                const login = await (0, credentials_1.readDbLogin)(this, config.credentialId);
                config.user = login.user;
                config.password = login.password;
            }
            catch (e) {
                this.sendTo(msg.from, msg.command, { error: `Cannot read the login from "${config.credentialId}": ${(0, errors_1.formatError)(e)}` }, msg.callback);
                return;
            }
        }
        if (config.dbtype === 'postgresql') {
            postgreSQLOptions = {
                host: config.host,
                user: config.user || '',
                password: config.password || '',
                port: config.port || undefined,
                // With "do not create database" the configured database must be tested directly: a
                // restricted role or a managed PostgreSQL may have no access to the maintenance DB
                // "postgres" at all, so testing against it reports a failure for a perfectly good
                // configuration (#404, #285).
                database: config.doNotCreateDatabase ? config.dbname || 'iobroker' : 'postgres',
                ssl: config.encrypt
                    ? {
                        rejectUnauthorized: !!config.rejectUnauthorized,
                    }
                    : undefined,
            };
        }
        else if (config.dbtype === 'mssql') {
            msSQLOptions = {
                server: config.host, // needed for MSSQL
                user: config.user || '',
                password: config.password || '',
                port: config.port || undefined,
                options: {
                    encrypt: !!config.encrypt,
                    trustServerCertificate: !config.rejectUnauthorized,
                },
            };
        }
        else if (config.dbtype === 'mysql') {
            mySQLOptions = (0, connection_options_1.buildMySQLOptions)(config);
        }
        else if (config.dbtype === 'sqlite') {
            sqLiteOptions = { fileName: this.getSqlLiteDir(config.fileName) };
        }
        // Of this test only: two tests can run at the same time (two browser windows), and with a shared timer
        // the first result cancelled the timeout of the second one, whose own result was then never sent.
        let timeout;
        let answered = false;
        const answer = (error) => {
            this.clearTimeout(timeout);
            if (!answered) {
                answered = true;
                this.sendTo(msg.from, msg.command, { error }, msg.callback);
            }
        };
        try {
            let client;
            if (config.dbtype === 'postgresql' && postgreSQLOptions) {
                client = new postgresql_client_1.PostgreSQLClient(postgreSQLOptions);
            }
            else if (config.dbtype === 'mssql' && msSQLOptions) {
                client = new mssql_client_1.MSSQLClient(msSQLOptions);
            }
            else if (config.dbtype === 'mysql' && mySQLOptions) {
                client = new mysql_client_1.MySQL2Client(mySQLOptions);
            }
            else if (config.dbtype === 'sqlite' && sqLiteOptions) {
                client = new sqlite3_client_1.SQLite3Client(sqLiteOptions);
            }
            else {
                this.sendTo(msg.from, msg.command, { error: 'Unknown DB type' }, msg.callback);
                return;
            }
            client.on?.('error', (err) => this.log.warn(`SQL client error: ${(0, errors_1.formatError)(err)}`));
            timeout = this.setTimeout(() => answer('connect timeout'), 5000);
            const err = await new Promise(resolve => client.connect((err) => {
                if (err) {
                    resolve(err);
                    return;
                }
                client.execute('SELECT 2 + 3 AS x', (err /* , rows, fields */) => {
                    client.disconnect();
                    resolve(err);
                });
            }));
            answer(err ? (0, errors_1.formatError)(err) : null);
        }
        catch (ex) {
            answer((0, errors_1.formatError)(ex));
        }
    }
    destroyDB(msg) {
        try {
            this.allScripts(this.sqlFuncs.destroy(this.config.dbname, this.config.doNotCreateDatabase), 0, err => {
                if (err) {
                    this.log.error(err.toString());
                    this.sendTo(msg.from, msg.command, { error: err.toString() }, msg.callback);
                }
                else {
                    this.sendTo(msg.from, msg.command, { error: null, result: 'deleted' }, msg.callback);
                    // restart adapter
                    setTimeout(() => this.getForeignObject(`system.adapter.${this.namespace}`, (err, obj) => {
                        if (!err && obj) {
                            void this.setForeignObject(obj._id, obj);
                        }
                        else {
                            this.log.error(`Cannot read object "system.adapter.${this.namespace}": ${err || 'Config does not exist'}`);
                            this.stop ? void this.stop() : void this.terminate();
                        }
                    }), 2000);
                }
            });
        }
        catch (ex) {
            return this.sendTo(msg.from, msg.command, { error: ex.toString() }, msg.callback);
        }
    }
    _userQuery(msg, callback) {
        try {
            if (typeof msg.message !== 'string' || !msg.message.length) {
                throw new Error('No query provided');
            }
            this.log.debug(msg.message);
            this.borrowClientFromPool((err, client) => {
                if (err || !client) {
                    this.sendTo(msg.from, msg.command, { error: err ? (0, errors_1.formatError)(err) : 'No client' }, msg.callback);
                    this.returnClientToPool(client);
                    callback?.();
                }
                else {
                    client.execute(msg.message, (err, rows /* , fields */) => {
                        this.returnClientToPool(client);
                        //convert ts for postgresql and ms sqlserver
                        if (!err && rows?.[0] && typeof rows[0].ts === 'string') {
                            for (let i = 0; i < rows.length; i++) {
                                rows[i].ts = parseInt(rows[i].ts, 10);
                            }
                        }
                        this.sendTo(msg.from, msg.command, { error: err ? err.toString() : null, result: rows }, msg.callback);
                        callback?.();
                    });
                }
            });
        }
        catch (err) {
            this.sendTo(msg.from, msg.command, { error: err.toString() }, msg.callback);
            callback?.();
        }
    }
    // execute custom query
    query(msg) {
        if (!this.multiRequests) {
            if (this.#queueFull()) {
                const error = `Cannot queue new requests, because more than ${MAX_TASKS}`;
                this.log.error(error);
                this.sendTo(msg.from, msg.command, { error }, msg.callback);
            }
            else {
                this.tasks.push({ operation: 'userQuery', msg });
                if (this.tasks.length === 1) {
                    this.processTasks();
                }
            }
        }
        else {
            this._userQuery(msg);
        }
    }
    // one script
    oneScript(script, cb) {
        try {
            this.borrowClientFromPool((err, client) => {
                if (err || !client) {
                    this.clientPool?.close();
                    this.activeConnections = 0;
                    this.clientPool = null;
                    this.#failWaiters();
                    this.setConnected(false);
                    this.logConnectionError(err || 'No database connection');
                    return cb?.(err || new Error('No database connection'));
                }
                this.log.debug(script);
                client.execute(script, (err) => {
                    this.log.debug(`Response: ${JSON.stringify(err)}`);
                    if (err) {
                        const typedError = err;
                        // Database 'iobroker' already exists. Choose a different database name.
                        if (typedError.number === 1801 ||
                            // There is already an object named 'sources' in the database.
                            typedError.number === 2714) {
                            // do nothing
                            err = null;
                        }
                        else if (typedError.message?.match(/^SQLITE_ERROR: table [\w_]+ already exists$/)) {
                            // do nothing
                            err = null;
                        }
                        else if (typedError.errno == 1007 || typedError.errno == 1050) {
                            // if a database exists or table exists,
                            // do nothing
                            err = null;
                        }
                        else if (typedError.code === '42P04') {
                            // if a database exists or table exists,
                            // do nothing
                            err = null;
                        }
                        else if (typedError.code === '42P07') {
                            const match = script.match(/CREATE\s+TABLE\s+(\w*)\s+\(/);
                            if (match) {
                                this.log.debug(`OK. Table "${match[1]}" yet exists`);
                                err = null;
                            }
                            else {
                                this.log.error(script);
                                this.log.error(err.toString());
                            }
                        }
                        else if (script.startsWith('CREATE INDEX')) {
                            this.log.info('Ignore Error on Create index. You might want to create the index yourself!');
                            this.log.info(script);
                            this.log.info(`${typedError.code}: ${err}`);
                            err = null;
                        }
                        else {
                            this.log.error(script);
                            this.log.error(err.toString());
                        }
                    }
                    this.returnClientToPool(client);
                    cb?.(err);
                });
            });
        }
        catch (ex) {
            this.log.error(ex);
            cb?.(ex);
        }
    }
    // all scripts
    allScripts(scripts, index, cb) {
        index ||= 0;
        if (scripts && index < scripts.length) {
            this.oneScript(scripts[index], err => {
                if (err) {
                    cb?.(err);
                }
                else {
                    this.allScripts(scripts, index + 1, cb);
                }
            });
        }
        else {
            cb?.();
        }
    }
    finish(callback) {
        const now = Date.now();
        // How many datapoints still have to report in. `allFinished()` used to be reached through a
        // counter shared by every write of every datapoint, which fired it as soon as any one of
        // them happened to finish last - see #577.
        let datapointsPending = 0;
        let allDispatched = false;
        const allFinished = () => {
            // A flush of the buffers (every 10 min, or because a buffer was full) can still be running
            // or queued: its rows are no longer in `list` but in `inFlight`. Closing the pool now
            // would fail them. Wait until they are done; the controller's stopTimeout is the limit.
            if (this.#writesInFlight > 0) {
                this.#onWritesDone = allFinished;
                return;
            }
            if (this.clientPool) {
                this.clientPool.close();
                this.activeConnections = 0;
                this.clientPool = null;
                this.#failWaiters();
                this.setConnected(false);
            }
            if (typeof this.finished === 'object') {
                setTimeout((cb) => {
                    for (let f = 0; f < cb.length; f++) {
                        typeof cb[f] === 'function' && cb[f]();
                    }
                }, 500, this.finished);
                this.finished = true;
            }
        };
        const datapointDone = () => {
            datapointsPending--;
            if (allDispatched && datapointsPending <= 0) {
                allFinished();
            }
        };
        /**
         * Write out everything one datapoint still holds, then report it done.
         *
         * The buffered values are flushed unconditionally. They used to be written only from inside
         * the `skipped` and `writeNulls` branches, so a datapoint with neither - every SQLite
         * instance, since writeNulls is forced off there - lost its buffer (#577).
         *
         * The counter is per datapoint. It used to be shared across all of them, so the flush ran on
         * whichever callback happened to bring the shared count to zero and only that one datapoint's
         * buffer was written; the same counter also let `allFinished()` close the pool while later
         * datapoints were still being dispatched.
         *
         * @param id the datapoint to finish
         */
        const finishId = (id) => {
            if (!this.sqlDPs[id]) {
                return datapointDone();
            }
            if (this.sqlDPs[id].relogTimeout) {
                clearTimeout(this.sqlDPs[id].relogTimeout);
                this.sqlDPs[id].relogTimeout = null;
            }
            if (this.sqlDPs[id].timeout) {
                clearTimeout(this.sqlDPs[id].timeout);
                this.sqlDPs[id].timeout = null;
            }
            const state = this.sqlDPs[id].state ? { ...this.sqlDPs[id].state } : null;
            // Values this datapoint has to write before its buffer goes out, so that the boundary
            // markers keep their order relative to the buffered values.
            let pendingWrites = 0;
            let flushed = false;
            const flushBuffer = () => {
                if (pendingWrites || flushed) {
                    return;
                }
                flushed = true;
                const buffered = this.sqlDPs[id]?.list;
                // Not every entry in sqlDPs is a configured datapoint: storeState, getHistory and
                // the object view create stubs with `sqlDPs[id] ||= {}` just to carry an index, and
                // those have no buffer. The datapoint can also disappear while the writes above are
                // still in flight.
                if (!buffered?.length) {
                    return datapointDone();
                }
                this.pushValuesIntoDB(id, buffered, () => datapointDone());
            };
            const writeDone = () => {
                pendingWrites--;
                flushBuffer();
            };
            if (this.sqlDPs[id].skipped &&
                !(this.sqlDPs[id].config && this.sqlDPs[id].config.disableSkippedValueLogging)) {
                pendingWrites++;
                this.pushValueIntoDB(id, this.sqlDPs[id].skipped, false, true, writeDone);
                this.sqlDPs[id].skipped = null;
            }
            const nullValue = {
                ack: true,
                val: null,
                ts: now,
                lc: now,
                q: 0x40,
                from: `system.adapter.${this.namespace}`,
            };
            if (this.sqlDPs[id].config && this.config.writeNulls) {
                pendingWrites++;
                if (this.sqlDPs[id].config.changesOnly && state && state.val !== null) {
                    state.ts = now;
                    state.from = `system.adapter.${this.namespace}`;
                    nullValue.ts += 4;
                    nullValue.lc += 4; // because of MS SQL
                    this.log.debug(`Write 1/2 "${state.val}" _id: ${id}`);
                    this.pushValueIntoDB(id, state, false, true, () => {
                        // terminate values with null to indicate adapter stop. timestamp + 1
                        this.log.debug(`Write 2/2 "null" _id: ${id}`);
                        this.pushValueIntoDB(id, nullValue, false, true, writeDone);
                    });
                }
                else {
                    // terminate values with null to indicate adapter stop. timestamp + 1
                    this.log.debug(`Write 0 NULL _id: ${id}`);
                    this.pushValueIntoDB(id, nullValue, false, true, writeDone);
                }
            }
            // Runs straight away when this datapoint had nothing else to write, otherwise the last
            // writeDone() gets here.
            flushBuffer();
        };
        if (!this.subscribeAll) {
            for (const _id in this.sqlDPs) {
                if (Object.prototype.hasOwnProperty.call(this.sqlDPs, _id) &&
                    Object.prototype.hasOwnProperty.call(this.sqlDPs, this.sqlDPs[_id].realId)) {
                    this.unsubscribeForeignStates(this.sqlDPs[_id].realId);
                }
            }
        }
        else {
            this.subscribeAll = false;
            this.unsubscribeForeignStates('*');
        }
        if (this.reconnectTimeout) {
            clearTimeout(this.reconnectTimeout);
            this.reconnectTimeout = null;
        }
        if (this.dpOverviewTimeout) {
            clearTimeout(this.dpOverviewTimeout);
            this.dpOverviewTimeout = null;
        }
        if (this.bufferChecker) {
            clearInterval(this.bufferChecker);
            this.bufferChecker = null;
        }
        if (this.#writeWindowTimer) {
            clearInterval(this.#writeWindowTimer);
            this.#writeWindowTimer = null;
        }
        if (this.finished) {
            if (callback) {
                if (this.finished === true) {
                    callback();
                }
                else {
                    this.finished.push(callback);
                }
            }
            return;
        }
        this.finished = [callback];
        // All datapoints at once. The dispatch used to be staggered by 1 s per 50 datapoints, so
        // beyond about 450 datapoints the last ones were only started after the 10 s `stopTimeout`
        // and their values were lost (#587). The load is limited elsewhere: by the connection limit
        // (`maxConnections`, writes wait in poolBorrowGuard) and, for SQLite, by the task queue,
        // which takes any number of inserts.
        const ids = Object.keys(this.sqlDPs);
        datapointsPending = ids.length;
        const dpcount = ids.length;
        for (const id of ids) {
            finishId(id);
        }
        // Only now may a datapoint reporting in finish the whole run: an early finisher must not
        // close the pool under the ones still being dispatched.
        allDispatched = true;
        if (dpcount && datapointsPending <= 0) {
            allFinished();
        }
        if (!dpcount) {
            if (this.clientPool) {
                this.clientPool.close();
                this.activeConnections = 0;
                this.clientPool = null;
                this.#failWaiters();
                this.setConnected(false);
            }
            // so that a second finish() (stopInstance message, then unload) does not wait forever
            this.finished = true;
            callback?.();
        }
    }
    processMessage(msg) {
        // A message with an unexpected shape (`getCounter` without `options`, `null` in an array, ...)
        // used to throw in the handler and take the adapter down with UNCAUGHT_EXCEPTION. The sender
        // gets the error instead.
        try {
            this.#dispatchMessage(msg);
        }
        catch (err) {
            this.log.error(`Cannot process "${msg.command}" ${JSON.stringify(msg.message)}: ${(0, errors_1.formatError)(err)}`);
            if (msg.callback) {
                this.sendTo(msg.from, msg.command, { error: `Invalid call: ${(0, errors_1.formatError)(err)}` }, msg.callback);
            }
        }
    }
    #dispatchMessage(msg) {
        // Answer with an error instead of dereferencing a `sqlFuncs` that is still null. Guarding
        // here covers every database-backed command at once; the alternative would be a check at
        // each of the ~30 `this.sqlFuncs!` uses, every one of which is only reachable from here
        // during this window. The decision itself lives in src/lib/messages.ts so that it can be
        // unit tested without importing this file - see the comment there.
        const notInitialized = (0, messages_1.guardUninitialized)(msg.command, !!this.sqlFuncs);
        if (notInitialized) {
            this.log.warn(`Cannot process "${msg.command}": the adapter is not initialized yet`);
            this.sendTo(msg.from, msg.command, notInitialized, msg.callback);
            return;
        }
        const change = this.#isOwnDatabase && msg.from !== OTHER_HOST ? (0, recordStore_1.getChange)(msg.command, msg.message) : null;
        if (change) {
            (0, redundancy_1.getPair)(this)?.changeRecords?.(change);
        }
        if (msg.command === 'help') {
            // what the instance answers, for AI agents and script authors; needs no database
            if (msg.callback) {
                this.sendTo(msg.from, msg.command, { help: help_1.HELP, commands: help_1.COMMANDS }, msg.callback);
            }
        }
        else if (msg.command === 'features') {
            this.sendTo(msg.from, msg.command, { supportedFeatures: ['update', 'delete', 'deleteRange', 'deleteAll', 'storeState'] }, msg.callback);
        }
        else if (msg.command === 'getHealth') {
            // the system health of admin: from what the adapter knows, without asking the database
            if (msg.callback) {
                this.sendTo(msg.from, msg.command, (0, health_1.healthFindings)(this.#healthInput()), msg.callback);
            }
        }
        else if (msg.command === 'getHistory') {
            this.getHistorySql(msg);
        }
        else if (msg.command === 'getCounter') {
            this.getCounterDiff(msg);
        }
        else if (msg.command === 'aggregate') {
            void this.answerStandard(msg, standardHistory_1.aggregate);
        }
        else if (msg.command === 'lastChange') {
            void this.answerStandard(msg, standardHistory_1.lastChange);
        }
        else if (msg.command === 'test') {
            // e.g. the directory of the SQLite file cannot be created: a rejection nobody handles stops the instance
            this.testConnection(msg).catch(e => {
                this.log.warn(`Cannot test the connection: ${(0, errors_1.formatError)(e)}`);
                if (msg.callback) {
                    this.sendTo(msg.from, msg.command, { error: (0, errors_1.formatError)(e) }, msg.callback);
                }
            });
        }
        else if (msg.command === 'destroy') {
            this.destroyDB(msg);
        }
        else if (msg.command === 'query') {
            this.query(msg);
        }
        else if (msg.command === 'update') {
            this.updateState(msg);
        }
        else if (msg.command === 'delete') {
            this.deleteHistoryEntry(msg);
        }
        else if (msg.command === 'deleteAll') {
            this.deleteStateAll(msg);
        }
        else if (msg.command === 'deleteRange') {
            this.deleteHistoryEntry(msg);
        }
        else if (msg.command === 'storeState') {
            this.storeState(msg).catch(e => {
                this.log.error(`Cannot store state: ${(0, errors_1.formatError)(e)}`);
                if (msg.callback) {
                    this.sendTo(msg.from, msg.command, { error: (0, errors_1.formatError)(e) }, msg.callback);
                }
            });
        }
        else if (msg.command === 'getRawEntries') {
            this.getRawEntries(msg);
        }
        else if (msg.command === 'getDatapoints') {
            this.getDatapoints(msg);
        }
        else if (msg.command === 'getDpStatistics') {
            this.getDpStatistics(msg);
        }
        else if (msg.command === 'cleanupOrphaned') {
            this.cleanupOrphaned(msg);
        }
        else if (msg.command === 'getDpOverview') {
            this.getDpOverview(msg);
        }
        else if (msg.command === 'enableHistory') {
            this.enableHistory(msg);
        }
        else if (msg.command === 'disableHistory') {
            this.disableHistory(msg);
        }
        else if (msg.command === 'getEnabledDPs') {
            this.getEnabledDPs(msg);
        }
        else if (msg.command === 'stopInstance') {
            void this.#waitForRemembered().then(() => this.finish(() => {
                if (msg.callback) {
                    this.sendTo(msg.from, msg.command, 'stopped', msg.callback);
                    setTimeout(() => (this.stop ? this.stop() : this.terminate?.()), 200);
                }
            }));
        }
        else {
            // a typo, or a command of a newer version: without an answer the sender waits for ever
            this.log.debug(`Unknown command "${msg.command}" from ${msg.from}`);
            if (msg.callback) {
                this.sendTo(msg.from, msg.command, { error: `Unknown command: ${msg.command}` }, msg.callback);
            }
        }
    }
    processStartValues(callback) {
        if (this.tasksStart?.length) {
            const task = this.tasksStart.shift();
            const sqlDP = this.sqlDPs[task.id];
            if (!sqlDP?.config) {
                // disabled since the start value was requested
                setImmediate(() => this.processStartValues(callback));
                return;
            }
            if (sqlDP.config.changesOnly) {
                void this.getForeignState(sqlDP.realId, (err, state) => {
                    const now = task.now || Date.now();
                    this.pushHistory(task.id, {
                        val: null,
                        ts: state ? now - 4 : now, // 4 is because of MS SQL
                        lc: state ? now - 4 : now, // 4 is because of MS SQL
                        ack: true,
                        q: 0x40,
                        from: `system.adapter.${this.namespace}`,
                    });
                    if (state) {
                        state.ts = now;
                        state.lc = now;
                        state.from = `system.adapter.${this.namespace}`;
                        this.pushHistory(task.id, state);
                    }
                    setImmediate(() => this.processStartValues());
                });
            }
            else {
                const now = Date.now();
                this.pushHistory(task.id, {
                    val: null,
                    ts: task.now || now,
                    lc: task.now || now,
                    ack: true,
                    q: 0x40,
                    from: `system.adapter.${this.namespace}`,
                });
                setImmediate(() => this.processStartValues());
            }
            if (sqlDP.config?.changesOnly && sqlDP.config.changesRelogInterval > 0) {
                if (sqlDP.relogTimeout) {
                    clearTimeout(sqlDP.relogTimeout);
                }
                sqlDP.relogTimeout = setTimeout((id) => this.reLogHelper(id), sqlDP.config.changesRelogInterval * 500 * Math.random() + sqlDP.config.changesRelogInterval * 500, task.id);
            }
        }
        else {
            callback && callback();
        }
    }
    writeNulls(id, now) {
        if (!id) {
            now = Date.now();
            Object.keys(this.sqlDPs)
                // whatever was remembered goes on without an interruption
                .filter(_id => this.sqlDPs[_id] && this.sqlDPs[_id].config && !this.#remembered.has(_id))
                .forEach(_id => this.writeNulls(_id, now));
        }
        else {
            now ||= Date.now();
            this.tasksStart.push({ id, now });
            if (this.tasksStart.length === 1 && this.sqlConnected) {
                this.processStartValues();
            }
        }
    }
    pushHistory(id, state, timerRelog) {
        timerRelog ||= false;
        // Push into DB
        if (this.sqlDPs[id]) {
            const settings = this.sqlDPs[id].config;
            if (!settings || !state) {
                return;
            }
            if (state && state.val === undefined) {
                return this.log.warn(`state value undefined received for ${id} which is not allowed. Ignoring.`);
            }
            if (typeof state.val === 'string') {
                const type = this.#knownType(id);
                if (type === undefined) {
                    // "1.10" is a number or a text, depending on the datapoint: first find out which
                    this.#lookUpType(id, state, err => !err && this.pushHistory(id, state, timerRelog));
                    return;
                }
                state.val = (0, values_1.textToNumber)(state.val, type);
            }
            if (settings.enableDebugLogs) {
                this.log.debug(`new value received for ${id} (storageType ${settings.storageType}), new-value=${state.val}, ts=${state.ts}, relog=${timerRelog}`);
            }
            let ignoreDebounce = false;
            if (!timerRelog) {
                const valueUnstable = !!this.sqlDPs[id].timeout;
                // When a debounce timer runs and the value is the same as the last one, ignore it
                if (this.sqlDPs[id].timeout && state.ts !== state.lc) {
                    settings.enableDebugLogs &&
                        this.log.debug(`value not changed debounce ${id}, value=${state.val}, ts=${state.ts}, debounce timer keeps running`);
                    return;
                }
                else if (this.sqlDPs[id].timeout) {
                    // if value changed, clear timer
                    settings.enableDebugLogs &&
                        this.log.debug(`value changed during debounce time ${id}, value=${state.val}, ts=${state.ts}, debounce timer restarted`);
                    clearTimeout(this.sqlDPs[id].timeout);
                    this.sqlDPs[id].timeout = null;
                }
                if (!valueUnstable &&
                    settings.blockTime &&
                    this.sqlDPs[id].state &&
                    this.sqlDPs[id].state.ts + settings.blockTime > state.ts) {
                    // Keep the blocked value for reLogHelper. It is deliberately NOT put into "skipped":
                    // that channel is flushed as soon as the next value passes, which would write blocked
                    // values after all and undermine blockTime, documented as "no further value is stored"
                    // during the window. Here it only replaces the stale value the relog timer would
                    // otherwise repeat - a PV inverter dropping from 500 W to 0 W and then staying there
                    // used to be relogged as 500 W for hours (issue #273).
                    this.sqlDPs[id].blocked = state;
                    settings.enableDebugLogs &&
                        this.log.debug(`value ignored blockTime ${id}, value=${state.val}, ts=${state.ts}, lastState.ts=${this.sqlDPs[id].state.ts}, blockTime=${settings.blockTime}`);
                    return;
                }
                if (settings.ignoreZero && (state.val === undefined || state.val === null || state.val === 0)) {
                    if (settings.enableDebugLogs) {
                        this.log.debug(`value ignore because zero or null ${id}, new-value=${state.val}, ts=${state.ts}`);
                    }
                    return;
                }
                if (typeof settings.ignoreBelowNumber === 'number' &&
                    typeof state.val === 'number' &&
                    state.val < settings.ignoreBelowNumber) {
                    if (settings.enableDebugLogs) {
                        this.log.debug(`value ignored because below ${settings.ignoreBelowNumber} for ${id}, new-value=${state.val}, ts=${state.ts}`);
                    }
                    return;
                }
                if (typeof settings.ignoreAboveNumber === 'number' &&
                    typeof state.val === 'number' &&
                    state.val > settings.ignoreAboveNumber) {
                    if (settings.enableDebugLogs) {
                        this.log.debug(`value ignored because above ${settings.ignoreAboveNumber} for ${id}, new-value=${state.val}, ts=${state.ts}`);
                    }
                    return;
                }
                if (this.sqlDPs[id].state && settings.changesOnly) {
                    if (!settings.changesRelogInterval) {
                        // Compare the value, not `ts !== lc`: an alias carries the lc of its
                        // source, so a source change its read converter rounds away still arrives
                        // with ts === lc (#295).
                        if ((0, values_1.isSameValue)(this.sqlDPs[id].state.val, state.val)) {
                            // remember new timestamp
                            if (!valueUnstable && !settings.disableSkippedValueLogging) {
                                this.sqlDPs[id].skipped = state;
                            }
                            settings.enableDebugLogs &&
                                this.log.debug(`value not changed ${id}, last-value=${this.sqlDPs[id].state.val}, new-value=${state.val}, ts=${state.ts}`);
                            return;
                        }
                    }
                    else if (this.sqlDPs[id].lastLogTime) {
                        if ((0, values_1.isSameValue)(this.sqlDPs[id].state.val, state.val) &&
                            Math.abs(this.sqlDPs[id].lastLogTime - state.ts) < settings.changesRelogInterval * 1000) {
                            // remember new timestamp
                            if (!valueUnstable && !settings.disableSkippedValueLogging) {
                                this.sqlDPs[id].skipped = state;
                            }
                            settings.enableDebugLogs &&
                                this.log.debug(`value not changed ${id}, last-value=${this.sqlDPs[id].state.val}, new-value=${state.val}, ts=${state.ts}`);
                            return;
                        }
                        if ((0, values_1.isSameValue)(this.sqlDPs[id].state.val, state.val)) {
                            settings.enableDebugLogs &&
                                this.log.debug(`value-not-changed-relog ${id}, value=${state.val}, lastLogTime=${this.sqlDPs[id].lastLogTime}, ts=${state.ts}`);
                            ignoreDebounce = true;
                        }
                    }
                    if (typeof state.val === 'number') {
                        if (this.sqlDPs[id].state.val !== null &&
                            settings.changesMinDelta &&
                            Math.abs(this.sqlDPs[id].state.val - state.val) < settings.changesMinDelta) {
                            if (!valueUnstable && !settings.disableSkippedValueLogging) {
                                this.sqlDPs[id].skipped = state;
                            }
                            if (settings.enableDebugLogs) {
                                this.log.debug(`Min-Delta not reached ${id}, last-value=${this.sqlDPs[id].state.val}, new-value=${state.val}, ts=${state.ts}`);
                            }
                            return;
                        }
                        if (settings.changesMinDelta && settings.enableDebugLogs) {
                            this.log.debug(`Min-Delta reached ${id}, last-value=${this.sqlDPs[id].state.val}, new-value=${state.val}, ts=${state.ts}`);
                        }
                    }
                    else if (settings.enableDebugLogs) {
                        this.log.debug(`Min-Delta ignored because no number ${id}, last-value=${this.sqlDPs[id].state.val}, new-value=${state.val}, ts=${state.ts}`);
                    }
                }
            }
            if (settings.counter && this.sqlDPs[id].state) {
                const type = this.sqlDPs[id].type;
                // The type of a new datapoint is resolved asynchronously; a value arriving before that
                // is no misconfiguration. Reporting "unknown" here also set counterTypeReported, so
                // a real mismatch found later was never reported (#587).
                const typeUnknown = type === undefined || type === null;
                // while the type is unknown, only numbers (and null) are compared
                const comparable = !typeUnknown || (typeof state.val !== 'string' && typeof this.sqlDPs[id].state.val !== 'string');
                if (!typeUnknown && type !== types.number) {
                    // Without the ID this is unsearchable: the message fires for every value of
                    // the misconfigured datapoint and says nothing about which one it is. Reported
                    // once per datapoint rather than once per value, because the repetition was
                    // half of the problem. See https://github.com/ioBroker/ioBroker.sql/issues/320
                    if (!this.sqlDPs[id].counterTypeReported) {
                        this.sqlDPs[id].counterTypeReported = true;
                        this.log.error((0, errors_1.counterTypeMismatch)(id, storageTypes[this.sqlDPs[id].type] ?? this.sqlDPs[id].type));
                    }
                }
                else if (comparable &&
                    (state.val === null ||
                        this.sqlDPs[id].state.val === null ||
                        state.val < this.sqlDPs[id].state.val)) {
                    // if the actual value is less then last seen counter, store both values
                    this.pushValueIntoDB(id, this.sqlDPs[id].state, true);
                    this.pushValueIntoDB(id, state, true);
                }
            }
            if (this.sqlDPs[id].relogTimeout) {
                clearTimeout(this.sqlDPs[id].relogTimeout);
                this.sqlDPs[id].relogTimeout = null;
            }
            if (timerRelog) {
                // The relog writes the value that blockTime dropped (#273). It becomes the value to
                // compare with: otherwise "changes only" still compares with the older value, and a
                // change back to that one is taken as "not changed" and lost (#587).
                if (state === this.sqlDPs[id].blocked) {
                    this.sqlDPs[id].state = state;
                    this.sqlDPs[id].blocked = null;
                }
                state = { ...state };
                state.ts = Date.now();
                state.from = `system.adapter.${this.namespace}`;
                settings.enableDebugLogs &&
                    this.log.debug(`timed-relog ${id}, value=${state.val}, lastLogTime=${this.sqlDPs[id].lastLogTime}, ts=${state.ts}`);
                ignoreDebounce = true;
            }
            else {
                if (settings.changesOnly && this.sqlDPs[id].skipped) {
                    settings.enableDebugLogs &&
                        this.log.debug(`Skipped value logged ${id}, value=${this.sqlDPs[id].skipped.val}, ts=${this.sqlDPs[id].skipped.ts}`);
                    this.pushHelper(id, this.sqlDPs[id].skipped);
                    this.sqlDPs[id].skipped = null;
                }
                if (this.sqlDPs[id].state &&
                    ((this.sqlDPs[id].state.val === null && state.val !== null) ||
                        (this.sqlDPs[id].state.val !== null && state.val === null))) {
                    ignoreDebounce = true;
                }
                else if (!this.sqlDPs[id].state && state.val === null) {
                    ignoreDebounce = true;
                }
            }
            if (settings.debounceTime && !ignoreDebounce && !timerRelog) {
                // Discard changes in the debounce time to store last stable value
                this.sqlDPs[id].timeout && clearTimeout(this.sqlDPs[id].timeout);
                this.sqlDPs[id].timeout = setTimeout((id, state) => {
                    if (!this.sqlDPs[id]) {
                        return;
                    }
                    this.sqlDPs[id].timeout = null;
                    this.sqlDPs[id].state = state;
                    // a newer value was logged, so any value dropped by blockTime before is obsolete
                    this.sqlDPs[id].blocked = null;
                    this.sqlDPs[id].lastLogTime = state.ts;
                    if (settings.enableDebugLogs) {
                        this.log.debug(`Value logged ${id}, value=${this.sqlDPs[id].state.val}, ts=${this.sqlDPs[id].state.ts}`);
                    }
                    this.pushHelper(id);
                    if (settings.changesOnly && settings.changesRelogInterval > 0) {
                        this.sqlDPs[id].relogTimeout = setTimeout((_id) => this.reLogHelper(_id), settings.changesRelogInterval * 1000, id);
                    }
                }, settings.debounceTime, id, state);
            }
            else {
                if (!timerRelog) {
                    this.sqlDPs[id].state = state;
                    // a newer value was logged, so any value dropped by blockTime before is obsolete
                    this.sqlDPs[id].blocked = null;
                }
                this.sqlDPs[id].lastLogTime = state.ts;
                if (settings.enableDebugLogs) {
                    this.log.debug(`Value logged ${id}, value=${this.sqlDPs[id].state?.val}, ts=${this.sqlDPs[id].state?.ts}`);
                }
                this.pushHelper(id, state);
                if (settings.changesOnly && settings.changesRelogInterval > 0) {
                    this.sqlDPs[id].relogTimeout = setTimeout((_id) => this.reLogHelper(_id), settings.changesRelogInterval * 1000, id);
                }
            }
        }
    }
    reLogHelper(_id) {
        if (!this.sqlDPs[_id]) {
            this.log.info(`non-existing id ${_id}`);
        }
        else {
            this.sqlDPs[_id].relogTimeout = null;
            if (this.sqlDPs[_id].skipped) {
                this.pushHistory(_id, this.sqlDPs[_id].skipped, true);
            }
            else if (this.sqlDPs[_id].blocked) {
                // a value dropped by blockTime is newer than the last logged one, so relog that
                // instead of repeating a value the datapoint has long left behind (issue #273)
                this.pushHistory(_id, this.sqlDPs[_id].blocked, true);
            }
            else if (this.sqlDPs[_id].state) {
                this.pushHistory(_id, this.sqlDPs[_id].state, true);
            }
            else {
                void this.getForeignState(this.sqlDPs[_id].realId, (err, state) => {
                    if (!this.sqlDPs[_id]) {
                        return; // disabled meanwhile
                    }
                    if (err) {
                        this.log.info(`init timed Relog: can not get State for ${_id} : ${err}`);
                    }
                    else if (!state) {
                        this.log.info(`init timed Relog: disable relog because state not set so far for ${_id}: ${JSON.stringify(state)}`);
                    }
                    else {
                        this.log.debug(`init timed Relog: getState ${_id}:  Value=${state.val}, ack=${state.ack}, ts=${state.ts}, lc=${state.lc}`);
                        this.sqlDPs[_id].state = state;
                        this.pushHistory(_id, this.sqlDPs[_id].state, true);
                    }
                });
            }
        }
    }
    /**
     * The data type a datapoint is stored with, or `undefined` as long as it is not known.
     *
     * With the automatic storage type, `config.storageType` is only filled in while the first value is written.
     * The type in the database is known before that. For a datapoint without settings (`storeState`), it is
     * the only one.
     *
     * @param id the datapoint
     */
    #knownType(id) {
        const { config, type, dbType } = this.sqlDPs[id];
        return config?.storageType ? types[config.storageType.toLowerCase()] : (type ?? dbType);
    }
    /**
     * Find out the data type of a datapoint before its first text is converted.
     *
     * The lookup is the one of the write (see prepareTaskCheckTypeAndDbId()), only earlier. The values wait in
     * the same queue, so they keep their order.
     *
     * @param id the datapoint
     * @param state the value; its type is the last resort if neither the object nor the state tells one
     * @param cb called when the type is known, or with an error if the datapoint was disabled meanwhile
     */
    #lookUpType(id, state, cb) {
        const val = typeof state.val === 'string' ? (0, values_1.textToNumber)(state.val, undefined) : state.val;
        this.tasksReadType.push({ id, state: { ...state, val }, cb });
        if (this.tasksReadType.length === 1) {
            this.processReadTypes();
        }
    }
    pushHelper(_id, state, cb) {
        if (!this.sqlDPs[_id] || (!this.sqlDPs[_id].state && !state)) {
            cb?.();
            return;
        }
        state ||= this.sqlDPs[_id].state;
        const _settings = this.sqlDPs[_id].config || {};
        let val = state.val;
        if (val !== null && (typeof val === 'object' || typeof val === 'undefined')) {
            val = JSON.stringify(val);
        }
        if (val !== null && val !== undefined) {
            if (_settings.enableDebugLogs) {
                this.log.debug(`Datatype ${_id}: Currently: ${typeof val}, StorageType: ${_settings.storageType}`);
            }
            const type = this.#knownType(_id);
            if (typeof val === 'string' && type === undefined) {
                // as in pushHistory(): converted now, a text like "1.10" would be lost
                this.#lookUpType(_id, state, err => (err ? cb?.(err) : this.pushHelper(_id, state, cb)));
                return;
            }
            if (typeof val === 'string' && type !== types.string) {
                _settings.enableDebugLogs && this.log.debug(`Do Automatic Datatype conversion for ${_id}`);
                val = (0, values_1.textToNumber)(val, type);
                if (val === 'true') {
                    val = true;
                }
                else if (val === 'false') {
                    val = false;
                }
            }
            if (_settings.storageType === 'String' && typeof val !== 'string') {
                val = val.toString();
            }
            else if (_settings.storageType === 'Number' && typeof val !== 'number') {
                if (typeof val === 'boolean') {
                    val = val ? 1 : 0;
                }
                else {
                    this.log.info(`Do not store value "${val}" for ${_id} because no number`);
                    // `storeState` waits for this callback; without it the message was never answered
                    cb?.();
                    return;
                }
            }
            else if (_settings.storageType === 'Boolean' && typeof val !== 'boolean') {
                val = !!val;
            }
        }
        else {
            _settings.enableDebugLogs && this.log.debug(`Datatype ${_id}: Currently: null`);
        }
        // A copy: `state` is the reference value of "Record changes only" (sqlDPs[id].state), and
        // the converted value must not replace it.
        this.pushValueIntoDB(_id, { ...state, val }, false, false, cb);
    }
    /**
     * MS SQL: find out whether the `name` columns are still `varchar` (tables created before #588), so that the names
     * are compared with the right kind of literal (see `varcharNames` in lib/mssql.ts). Other databases: nothing to do.
     * An error is logged and the start goes on with `N'...'` literals, as for new tables.
     *
     * @param cb called when done
     */
    #readNameColumnTypes(cb) {
        if (this.config.dbtype !== 'mssql') {
            return cb();
        }
        const query = MSSQL.getNameColumnTypes(this.config.dbname);
        this.borrowClientFromPool((err, client) => {
            if (err || !client) {
                this.returnClientToPool(client);
                this.log.warn(`Cannot read the column types of the tables: ${err?.message || 'no client'}`);
                return cb();
            }
            client.execute(query, (err, rows) => {
                this.returnClientToPool(client);
                if (err) {
                    this.log.warn(`Cannot read the column types of the tables: ${err.message}`);
                }
                else {
                    MSSQL.setNameColumnTypes(this.config.dbname, rows || []);
                    if (rows?.some(row => !String(row.type).toLowerCase().startsWith('n'))) {
                        this.log.debug('The tables were created by an older version (varchar names). Names with characters outside the code page of the database are stored as "?". The README explains how to convert the tables.');
                    }
                }
                cb();
            });
        });
    }
    getAllIds(cb) {
        const query = this.sqlFuncs.getIdSelect(this.config.dbname);
        this.#debugStatement(query);
        this.borrowClientFromPool((err, client) => {
            if (err || !client) {
                this.returnClientToPool(client);
                return cb?.(err || new Error('No client'));
            }
            client.execute(query, (err, rows) => {
                this.returnClientToPool(client);
                if (err) {
                    this.log.error(`Cannot select ${(0, statement_1.statementToString)(query)}: ${err}`);
                    return cb?.(err);
                }
                this.#isNewDatabase ??= !rows?.length;
                if (rows?.length) {
                    let id;
                    for (let r = 0; r < rows.length; r++) {
                        id = rows[r].name;
                        this.sqlDPs[id] ||= {};
                        this.sqlDPs[id].index = rows[r].id;
                        if (rows[r].type !== null) {
                            this.sqlDPs[id].dbType = rows[r].type;
                        }
                    }
                }
                cb?.();
            });
        });
    }
    getAllFroms(cb) {
        const query = this.sqlFuncs.getFromSelect(this.config.dbname);
        this.#debugStatement(query);
        this.borrowClientFromPool((err, client) => {
            if (err || !client) {
                this.returnClientToPool(client);
                return cb?.(err || new Error('No client'));
            }
            client.execute(query, (err, rows /* , fields */) => {
                this.returnClientToPool(client);
                if (err) {
                    this.log.error(`Cannot select ${(0, statement_1.statementToString)(query)}: ${err}`);
                    return cb?.(err);
                }
                if (rows?.length) {
                    for (let r = 0; r < rows.length; r++) {
                        this.from[rows[r].name] = rows[r].id;
                    }
                }
                cb?.();
            });
        });
    }
    _checkRetention(query, cb) {
        this.#debugStatement(query);
        this.borrowClientFromPool((err, client) => {
            if (err || !client) {
                this.returnClientToPool(client);
                this.log.error(err ? (0, errors_1.formatError)(err) : 'No client');
                cb?.();
            }
            else {
                client.execute(query, (err) => {
                    this.returnClientToPool(client);
                    if (err) {
                        this.log.warn(`Retention: Cannot delete ${(0, statement_1.statementToString)(query)}: ${err}`);
                    }
                    cb?.();
                });
            }
        });
    }
    checkRetention(id) {
        // The last write of the stop also gets here. The pool is closed right after it, so the deletes would
        // only fail with "No database connection". The first write after the start checks the retention anyway.
        if (this.finished) {
            return;
        }
        if (this.sqlDPs[id]?.config?.retention) {
            const dt = Date.now();
            // check every 6 hours
            if (!this.sqlDPs[id].lastCheck || dt - this.sqlDPs[id].lastCheck >= 21600000 /* 6 hours */) {
                this.sqlDPs[id].lastCheck = dt;
                if (!dbNames[this.sqlDPs[id].type]) {
                    this.log.error(`No type ${this.sqlDPs[id].type} found for ${id}. Retention is not possible.`);
                }
                else {
                    const query = this.sqlFuncs.retention(this.config.dbname, this.sqlDPs[id].index, dbNames[this.sqlDPs[id].type], this.sqlDPs[id].config.retention);
                    if (!this.multiRequests) {
                        if (this.#queueFull()) {
                            return this.log.error(`Cannot queue new requests, because more than ${MAX_TASKS}`);
                        }
                        const start = this.tasks.length === 1;
                        this.tasks.push({ operation: 'delete', query });
                        // delete counters too
                        if (this.sqlDPs[id] && this.sqlDPs[id].type === 0) {
                            // 0 === number
                            const query = this.sqlFuncs.retention(this.config.dbname, this.sqlDPs[id].index, 'ts_counter', this.sqlDPs[id].config.retention);
                            this.tasks.push({ operation: 'delete', query });
                        }
                        start && this.processTasks();
                    }
                    else {
                        this._checkRetention(query, () => {
                            // delete counters too
                            if (this.sqlDPs[id] && this.sqlDPs[id].type === 0) {
                                // 0 === number
                                const query = this.sqlFuncs.retention(this.config.dbname, this.sqlDPs[id].index, 'ts_counter', this.sqlDPs[id].config.retention);
                                this._checkRetention(query);
                            }
                        });
                    }
                }
            }
        }
    }
    /**
     * Write one batch of values.
     *
     * The batch is split into groups of one table with at most 500 rows, and each group is one INSERT.
     * They must be sent one by one: no driver here is configured for multi-statement batches (mysql2
     * needs `multipleStatements`, node-sqlite3's run() takes a single statement), and enabling that
     * would only widen the injection surface of the `query` message. All statements share one borrowed
     * connection, and the first failure aborts the rest.
     *
     * The error is passed on (#587). Before, it was only logged and the whole batch was gone, while
     * `storeState` answered with success. If the database was not reachable - no connection from the
     * pool, or the connection broke - the rows that were not written are passed on as well, the group
     * that failed and all after it, so the caller can keep them for a retry. On an SQL error they are
     * not: the same rows would fail again.
     *
     * @param list the rows of one datapoint
     * @param index the database ID of the datapoint
     * @param id the ioBroker ID, for the log and the retention check
     * @param cb the error, and the unwritten rows if a retry makes sense
     */
    _insertValuesIntoDB(list, index, id, cb) {
        const groups = (0, write_buffer_1.splitBatch)(list);
        const limit = Math.min(this.config.maxConnections, INSERT_CONNECTIONS);
        this.borrowClientFromPool((err, client) => {
            if (err || !client) {
                this.returnClientToPool(client);
                const error = err || new Error('No client');
                // While the database is down every write fails: the failed connect is logged (once,
                // repeated hourly), the rows kept for the next write are reported by #keepForRetry.
                if (error.code !== DB_UNREACHABLE) {
                    this.logConnectionError(error);
                }
                cb?.(error, list);
                return;
            }
            const next = (i) => {
                if (i >= groups.length) {
                    this.returnClientToPool(client);
                    this.checkRetention(id);
                    cb?.();
                    return;
                }
                const queries = this.sqlFuncs.insert(this.config.dbname, index, groups[i]);
                const run = (q) => {
                    if (q >= queries.length) {
                        next(i + 1);
                        return;
                    }
                    this.#debugStatement(queries[q]);
                    client.execute(queries[q], (err /* , rows, fields */) => {
                        if (err) {
                            this.returnClientToPool(client);
                            this.log.error(`Cannot insert ${(0, statement_1.statementToString)(queries[q])}: ${err} (id: ${id})`);
                            cb?.(err, (0, errors_1.isConnectionError)(err) ? groups.slice(i).flat() : undefined);
                            return;
                        }
                        run(q + 1);
                    });
                };
                run(0);
            };
            next(0);
        }, limit);
    }
    _executeQuery(query, id, cb) {
        this.#debugStatement(query);
        this.borrowClientFromPool((err, client) => {
            if (err || !client) {
                this.returnClientToPool(client);
                this.log.error(err ? (0, errors_1.formatError)(err) : 'No client');
                cb?.(err || new Error('No client'));
            }
            else {
                client.execute(query, (err) => {
                    this.returnClientToPool(client);
                    if (err) {
                        this.log.error(`Cannot query ${(0, statement_1.statementToString)(query)}: ${err} (id: ${id})`);
                    }
                    cb?.(err);
                });
            }
        });
    }
    processReadTypes() {
        if (this.tasksReadType?.length) {
            const task = this.tasksReadType[0];
            if (!this.sqlDPs[task.id]) {
                this.log.warn(`Ignore type lookup for ${task.id} because not enabled anymore`);
                task.cb?.(new Error(`Ignore type lookup for ${task.id} because not enabled anymore`));
                task.cb = null;
                setImmediate(() => {
                    this.tasksReadType.shift();
                    this.processReadTypes();
                });
                return;
            }
            const sqlDP = this.sqlDPs[task.id];
            this.log.debug(`Type set in Def for ${task.id}: ${this.sqlDPs[task.id].config && this.sqlDPs[task.id].config.storageType}`);
            if (sqlDP.config?.storageType) {
                sqlDP.type = types[sqlDP.config.storageType.toLowerCase()];
                this.log.debug(`Type (from Def) for ${task.id}: ${sqlDP.type}`);
                this.processVerifyTypes(task);
            }
            else if (sqlDP.dbType !== undefined) {
                sqlDP.type = sqlDP.dbType;
                if (sqlDP.config) {
                    sqlDP.config.storageType = storageTypes[sqlDP.type];
                    sqlDP.storageTypeDetected = true;
                }
                this.log.debug(`Type (from DB-Type) for ${task.id}: ${sqlDP.type}`);
                this.processVerifyTypes(task);
            }
            else {
                void this.getForeignObject(sqlDP.realId, (err, obj) => {
                    if (err) {
                        this.log.warn(`Error while get Object for Def for ${sqlDP.realId}: ${err}`);
                    }
                    if (this.sqlDPs[task.id] !== sqlDP) {
                        // disabled meanwhile (answered with an error there), or replaced by reInit() after a change
                        // of its settings: look up the type of the new entry
                        this.processReadTypes();
                    }
                    else if (obj?.common?.type && types[obj.common.type.toLowerCase()] !== undefined) {
                        // read type from object
                        this.log.debug(`${obj.common.type.toLowerCase()} / ${types[obj.common.type.toLowerCase()]} / ${JSON.stringify(obj.common)}`);
                        sqlDP.type = types[obj.common.type.toLowerCase()];
                        if (sqlDP.config) {
                            sqlDP.config.storageType = storageTypes[sqlDP.type];
                            sqlDP.storageTypeDetected = true;
                        }
                        this.log.debug(`Type (from Obj) for ${task.id}: ${sqlDP.type}`);
                        this.processVerifyTypes(task);
                    }
                    else if (sqlDP.type === undefined) {
                        void this.getForeignState(sqlDP.realId, (err, state) => {
                            if (this.sqlDPs[task.id] !== sqlDP) {
                                this.processReadTypes(); // as above
                                return;
                            }
                            if (err && task.state) {
                                this.log.warn(`Fallback to type of current state value because no other valid type found`);
                                state = task.state;
                            }
                            if (state &&
                                state.val !== null &&
                                state.val !== undefined &&
                                types[typeof state.val] !== undefined) {
                                this.sqlDPs[task.id].type = types[typeof state.val];
                                if (this.sqlDPs[task.id].config) {
                                    this.sqlDPs[task.id].config.storageType = storageTypes[this.sqlDPs[task.id].type];
                                    this.sqlDPs[task.id].storageTypeDetected = true;
                                }
                            }
                            else {
                                this.log.warn(`Store data for ${task.id} as string because no other valid type found (${state ? typeof state.val : 'state not existing'})`);
                                this.sqlDPs[task.id].type = 1; // string
                            }
                            this.log.debug(`Type (from State) for ${task.id}: ${this.sqlDPs[task.id].type}`);
                            this.processVerifyTypes(task);
                        });
                    }
                    else {
                        // all OK
                        task.cb?.();
                        task.cb = null;
                        this.tasksReadType.shift();
                        this.processReadTypes();
                    }
                });
            }
        }
    }
    processVerifyTypes(task) {
        const sqlDP = this.sqlDPs[task.id];
        const goOn = () => {
            if (this.sqlDPs[task.id] === sqlDP) {
                this.processVerifyTypes(task);
            }
            else {
                // disabled or replaced while the type was written, as in processReadTypes()
                this.processReadTypes();
            }
        };
        if (this.sqlDPs[task.id].index !== undefined &&
            this.sqlDPs[task.id].type !== undefined &&
            this.sqlDPs[task.id].type !== this.sqlDPs[task.id].dbType) {
            this.sqlDPs[task.id].dbType = this.sqlDPs[task.id].type;
            const query = this.sqlFuncs.getIdUpdate(this.config.dbname, this.sqlDPs[task.id].index, this.sqlDPs[task.id].type);
            this.#debugStatement(query);
            return this.borrowClientFromPool((err, client) => {
                if (err || !client) {
                    this.returnClientToPool(client);
                    goOn();
                    return;
                }
                client.execute(query, err => {
                    this.returnClientToPool(client);
                    if (err) {
                        this.log.error(`error updating history config for ${task.id} to pin datatype: ${(0, statement_1.statementToString)(query)}: ${err}`);
                    }
                    else {
                        this.log.info(`changed history configuration to pin detected datatype for ${task.id}`);
                    }
                    goOn();
                });
            });
        }
        task.cb?.();
        task.cb = null;
        // The queue has one entry per value, not per datapoint: every value that arrives before the type
        // of its datapoint is known waits here. A pause of 50 ms per entry limited the start with many
        // datapoints to 20 values per second (2000 datapoints: more than a minute and a half, with the
        // values piling up in memory). The lookups still run one after the other.
        setImmediate(() => {
            this.tasksReadType.shift();
            this.processReadTypes();
        });
    }
    prepareTaskReadDbId(id, state, isCounter, cb) {
        if (!this.sqlDPs[id]) {
            cb?.(new Error(`${id} not active any more`));
            return;
        }
        const type = this.sqlDPs[id].type;
        if (type === undefined) {
            // Can not happen anymore
            let warn;
            if (state.val === null) {
                warn = `Ignore null value for ${id} because no type defined till now.`;
            }
            else {
                warn = `Cannot store values of type "${typeof state.val}" for ${id}`;
            }
            this.log.warn(warn);
            cb?.(new Error(warn));
            return;
        }
        let tmpState;
        // get SQL id of state
        if (this.sqlDPs[id].index === undefined) {
            this.sqlDPs[id].isRunning ||= [];
            tmpState = { ...state };
            const waiting = this.sqlDPs[id].isRunning;
            waiting.push({ id, state: tmpState, cb, isCounter });
            if (waiting.length === 1) {
                // read or create in DB
                return this.getId(id, type, err => {
                    // The datapoint can be disabled or deleted while the lookup runs. Then
                    // this.sqlDPs[id] is gone; reading it threw inside the driver callback (uncaught).
                    // The waiting list is kept in a local, so its callbacks are still answered.
                    const sqlDP = this.sqlDPs[id];
                    this.log.debug(`prepareTaskCheckTypeAndDbId getId Result - isRunning length = ${waiting.length}`);
                    if (sqlDP?.isRunning === waiting) {
                        sqlDP.isRunning = undefined;
                    }
                    if (err) {
                        this.log.warn(`Cannot get index of "${id}": ${err}`);
                        waiting.forEach(r => r.cb?.(new Error(`Cannot get index of "${r.id}": ${err}`)));
                    }
                    else {
                        waiting.forEach(r => r.cb?.());
                    }
                });
            }
            return;
        }
        // get from
        if (!isCounter && state.from && !this.from[state.from]) {
            this.isFromRunning[state.from] ||= [];
            tmpState = { ...state };
            const isFromRunning = this.isFromRunning[state.from];
            isFromRunning.push({ id, state: tmpState, cb });
            if (isFromRunning.length === 1) {
                // read or create in DB
                return this.getFrom(state.from, (err, from) => {
                    this.log.debug(`prepareTaskCheckTypeAndDbId getFrom ${from} Result - isRunning length = ${this.isFromRunning[from] ? this.isFromRunning[from].length : 'none'}`);
                    if (err) {
                        this.log.warn(`Cannot get "from" for "${from}": ${err}`);
                        this.isFromRunning[from]?.forEach(f => f.cb?.(new Error(`Cannot get "from" for "${from}": ${err}`)));
                    }
                    else {
                        this.isFromRunning[from]?.forEach(f => f.cb?.());
                    }
                    this.isFromRunning[from] = null;
                });
            }
            return;
        }
        if (state.ts) {
            state.ts = parseInt(state.ts, 10);
        }
        try {
            if (state.val !== null && typeof state.val === 'object') {
                state.val = JSON.stringify(state.val);
            }
        }
        catch {
            const error = `Cannot convert the object value "${id}"`;
            this.log.error(error);
            cb?.(new Error(error));
            return;
        }
        cb?.();
    }
    prepareTaskCheckTypeAndDbId(id, state, isCounter, cb) {
        // check if we know about this ID
        if (!this.sqlDPs[id]) {
            if (cb) {
                setImmediate(() => cb(new Error(`Unknown ID: ${id}`)));
            }
            return;
        }
        // Check SQL connection
        if (!this.clientPool) {
            this.log.warn(`No connection to the database, cannot store the value of "${id}"`);
            if (cb) {
                setImmediate(() => cb(new Error('No Connection to database')));
            }
            return;
        }
        this.log.debug(`prepareTaskCheckTypeAndDbId CALLED for ${id}`);
        // read type of value
        if (this.sqlDPs[id].type !== undefined) {
            this.prepareTaskReadDbId(id, state, isCounter, cb);
        }
        else {
            // read type from DB
            this.tasksReadType.push({
                id,
                state,
                cb: err => {
                    if (err) {
                        cb?.(err);
                    }
                    else {
                        this.prepareTaskReadDbId(id, state, isCounter, cb);
                    }
                },
            });
            if (this.tasksReadType.length === 1) {
                this.processReadTypes();
            }
        }
    }
    pushValueIntoDB(id, state, isCounter, storeInCacheOnly, cb) {
        if (!this.sqlDPs[id] || !state) {
            return cb?.();
        }
        // runs for every value: no JSON.stringify unless the line is written
        if (this.#isDebug()) {
            this.log.debug(`pushValueIntoDB called for ${id} (type: ${this.sqlDPs[id].type}, ID: ${this.sqlDPs[id].index}) and state: ${JSON.stringify(state)}`);
        }
        this.prepareTaskCheckTypeAndDbId(id, state, isCounter, (err) => {
            if (!this.sqlDPs[id]) {
                return cb?.();
            }
            if (this.#isDebug()) {
                this.log.debug(`pushValueIntoDB-prepareTaskCheckTypeAndDbId RESULT for ${id} (type: ${this.sqlDPs[id].type}, ID: ${this.sqlDPs[id].index}) and state: ${JSON.stringify(state)}: ${err}`);
            }
            if (err) {
                return cb?.(err);
            }
            const type = this.sqlDPs[id].type;
            // The markers in ts_counter keep their timestamp, and they do not take one in the table of the values
            if (!isCounter) {
                state.ts = uniqueTs((this.sqlDPs[id].tsRuns ||= []), state.ts);
            }
            // if it was not deleted in this time
            this.sqlDPs[id].list ||= [];
            this.sqlDPs[id].list.push({
                state,
                from: state.from ? this.from[state.from] : 0,
                table: isCounter ? 'ts_counter' : dbNames[type],
            });
            const _settings = this.sqlDPs[id].config || {};
            const maxLength = _settings.maxLength !== undefined ? _settings.maxLength : this.config.maxLength || 0;
            const buffered = this.sqlDPs[id].list.length;
            // With a write window, its timer writes the buffers. A datapoint is only written earlier when its
            // buffer passes its own "max length", or fills a whole INSERT.
            const full = this.#writeWindowOn()
                ? (maxLength > 0 && buffered > maxLength) || buffered >= write_buffer_1.ROWS_PER_STATEMENT
                : buffered > maxLength;
            if ((cb || (_settings && full)) && !storeInCacheOnly) {
                this.storeCached(id, cb);
            }
            else if (cb && storeInCacheOnly) {
                setImmediate(cb);
            }
        });
    }
    /**
     * Keep rows that could not be written, because the database was not reachable, for the next write
     * of the datapoint.
     *
     * The rows go in front of the values logged in the meantime; beyond the cap the oldest are dropped.
     * The order in the database does not depend on it, the rows are keyed by timestamp.
     * If the connection broke after the server had committed the statement, its rows are sent again:
     * the tables with a primary key ignore the duplicate, `ts_counter` (MySQL/PostgreSQL) and the MSSQL
     * tables get it twice.
     *
     * Not when the adapter stops or the datapoint is being disabled: nothing would write the buffer
     * any more.
     *
     * Besides the limit per datapoint, all datapoints together keep at most {@link MAX_KEPT_ROWS} rows,
     * so the memory stays bounded however many datapoints are logged. The warning is one line for all
     * datapoints, at most once per {@link KEPT_LOG_INTERVAL}: during an outage every write fails.
     *
     * @param id the datapoint
     * @param unwritten the rows that were not written
     * @returns how many of the rows are kept
     */
    #keepForRetry(id, unwritten) {
        const sqlDP = this.sqlDPs[id];
        if (!sqlDP || this.finished || sqlDP.config?.enabled === false) {
            this.log.warn(`${unwritten.length} values of ${id} were not stored, the database is not reachable`);
            return 0;
        }
        const now = Date.now();
        const report = now - this.#keptLoggedAt >= KEPT_LOG_INTERVAL;
        if (report) {
            this.#recountKept();
        }
        const { list, dropped } = (0, write_buffer_1.requeue)(sqlDP.list, unwritten, (0, write_buffer_1.requeueCap)(sqlDP.list?.length || 0, this.#keptTotal));
        sqlDP.list = list;
        const kept = unwritten.length - dropped;
        if (kept) {
            this.#kept.set(id, (this.#kept.get(id) || 0) + kept);
            this.#keptTotal += kept;
        }
        this.#keptDropped += dropped;
        // for the system health of admin: since when, and how many were dropped since then
        if ((kept || dropped) && !this.#keptSince) {
            this.#keptSince = now;
        }
        this.#keptDroppedTotal += dropped;
        if (report) {
            this.#keptLoggedAt = now;
            const lost = this.#takeDroppedText();
            this.log.warn(`Database not reachable, ${this.#keptTotal} values of ${this.#kept.size} datapoints are kept for the next write${lost ? `; ${lost}` : ''}`);
        }
        return kept;
    }
    /**
     * Forget the kept rows of a datapoint whose buffer goes to the database now: if the write fails
     * again, {@link #keepForRetry} counts them anew. Until {@link #bufferWritten} they count as being retried.
     *
     * @param id the datapoint
     * @param inFlightId the key of the buffer in `inFlight`
     */
    #releaseKept(id, inFlightId) {
        const kept = this.#kept.get(id);
        if (kept) {
            this.#keptTotal -= kept;
            this.#kept.delete(id);
            this.#retrying.set(inFlightId, { id, count: kept });
        }
    }
    /** The kept rows are written or refused: the episode for the system health of admin is over once none is left */
    #endKeptEpisode() {
        if (!this.#keptSince) {
            return;
        }
        this.#recountKept();
        if (!this.#keptTotal && !this.#retrying.size) {
            this.#keptSince = 0;
            this.#keptDroppedTotal = 0;
            this.#keptError = '';
        }
    }
    /**
     * Count the kept rows again. A buffer can also be emptied by the `delete` message, and a datapoint
     * can be removed while it still has kept rows; without this the total would only ever grow.
     */
    #recountKept() {
        this.#keptTotal = 0;
        for (const [id, count] of this.#kept) {
            const kept = Math.min(count, this.sqlDPs[id]?.list?.length || 0);
            if (kept) {
                this.#kept.set(id, kept);
                this.#keptTotal += kept;
            }
            else {
                this.#kept.delete(id);
            }
        }
    }
    /** The rows dropped because of the limits since the last warning as text, and reset the count */
    #takeDroppedText() {
        if (!this.#keptDropped) {
            return '';
        }
        const text = `${this.#keptDropped} older values were dropped (at most ${write_buffer_1.MAX_REQUEUED_ROWS} per datapoint and ${write_buffer_1.MAX_KEPT_ROWS} in total are kept)`;
        this.#keptDropped = 0;
        return text;
    }
    /** Rows kept for a retry, per datapoint */
    #kept = new Map();
    /** Rows kept for a retry, all datapoints together */
    #keptTotal = 0;
    /** Kept rows that were dropped because of the limits since the last warning */
    #keptDropped = 0;
    /** When the warning about kept values was logged last */
    #keptLoggedAt = 0;
    /**
     * Kept rows that are being written again, by the key in `inFlight`. With a database that does not answer, a
     * retry takes until its timeout, and the rows are not safe before it is done.
     */
    #retrying = new Map();
    /** Since when values are kept for a retry (0: none), for the system health of admin */
    #keptSince = 0;
    /** Kept rows dropped because of the limits since {@link #keptSince} */
    #keptDroppedTotal = 0;
    /** Why the last write whose rows were kept failed */
    #keptError = '';
    /** Requests the full task queue refused, see {@link #queueFull} */
    #queueRefused = null;
    /** The datapoints whose last write the database refused (not a lost connection): their values are lost */
    #writeFailed = new Map();
    /**
     * Remember that the database refused the rows of a datapoint, for the system health of admin, until a write of
     * it works again
     *
     * @param id the datapoint
     * @param err the error of the write
     */
    #noteWriteFailed(id, err) {
        // bounded: admin takes at most 20 findings anyway
        if (!this.#writeFailed.has(id) && this.#writeFailed.size >= 100) {
            const oldest = this.#writeFailed.keys().next().value;
            if (oldest !== undefined) {
                this.#writeFailed.delete(oldest);
            }
        }
        this.#writeFailed.delete(id);
        this.#writeFailed.set(id, { error: (0, errors_1.formatError)(err), ts: Date.now() });
    }
    /** What the system health of admin gets: from memory, without asking the database */
    #healthInput() {
        this.#recountKept();
        let kept = null;
        let count = this.#keptTotal;
        const datapoints = new Set(this.#kept.keys());
        for (const retry of this.#retrying.values()) {
            count += retry.count;
            datapoints.add(retry.id);
        }
        if (this.#keptSince && (count || this.#keptDroppedTotal)) {
            kept = {
                count,
                datapoints: datapoints.size,
                since: this.#keptSince,
                dropped: this.#keptDroppedTotal,
                error: this.#keptError,
            };
        }
        const writeFailed = [];
        for (const [id, failure] of this.#writeFailed) {
            // a datapoint that is no longer logged writes nothing any more
            if (this.sqlDPs[id]) {
                writeFailed.push({ id, ...failure });
            }
        }
        return { kept, queueFull: this.#queueRefused, writeFailed, maxTasks: MAX_TASKS };
    }
    /** Whether the removed `NO_BACKSLASH_ESCAPES` was logged; the pool opens a new connection every minute */
    #sqlModeLogged = false;
    /** Writes started by storeCached() that have not called back yet */
    #writesInFlight = 0;
    /** Waiting for #writesInFlight to reach 0 (the stop, before the pool is closed) */
    #onWritesDone = null;
    #writeFinished() {
        if (--this.#writesInFlight <= 0) {
            this.#writesInFlight = 0;
            const done = this.#onWritesDone;
            this.#onWritesDone = null;
            done?.();
        }
    }
    /** Errors of failed inserts whose rows were kept for a retry; weak, so they go with the error */
    #keptErrors = new WeakSet();
    storeCached(onlyId, cb) {
        let count = 0;
        // With `onlyId` (a full buffer, for every value with maxLength 0) only that datapoint: looping
        // over all datapoints to find it cost O(n) per value.
        const ids = onlyId !== undefined
            ? Object.prototype.hasOwnProperty.call(this.sqlDPs, onlyId)
                ? [onlyId]
                : []
            : Object.keys(this.sqlDPs);
        for (const id of ids) {
            // `ids` is a snapshot; `for...in` skipped datapoints that were deleted during the loop
            if (!this.sqlDPs[id]) {
                continue;
            }
            const _settings = this.sqlDPs[id].config || {};
            if (_settings && this.sqlDPs[id]?.list?.length) {
                if (_settings.enableDebugLogs) {
                    this.log.debug(`inserting ${this.sqlDPs[id].list.length} entries from ${id} to DB`);
                }
                const inFlightId = `${id}_${Date.now()}_${Math.random()}`;
                this.sqlDPs[id].inFlight ||= {};
                this.sqlDPs[id].inFlight[inFlightId] = this.sqlDPs[id].list;
                this.sqlDPs[id].list = [];
                this.#releaseKept(id, inFlightId);
                count++;
                this.#writesInFlight++;
                this.pushValuesIntoDB(id, this.sqlDPs[id].inFlight[inFlightId], (err, unwritten) => {
                    err = this.#bufferWritten(id, inFlightId, err, unwritten);
                    if (!--count && cb) {
                        cb?.(err);
                        cb = null;
                    }
                });
                if (onlyId !== undefined) {
                    break;
                }
            }
        }
        if (!count && cb) {
            cb();
        }
    }
    /**
     * After the write of a buffer that storeCached() or the write window moved to `inFlight`: the rows leave
     * `inFlight`, rows that could not be written are kept for the next write, and the stop learns that this
     * write is done.
     *
     * @param id the datapoint
     * @param inFlightId the key of the rows in `inFlight`
     * @param err the error of the write
     * @param unwritten the rows that were not written, if a retry makes sense
     * @returns the error to report to the caller
     */
    #bufferWritten(id, inFlightId, err, unwritten) {
        this.#writeFinished();
        this.#retrying.delete(inFlightId);
        if (this.sqlDPs[id]?.inFlight?.[inFlightId]) {
            delete this.sqlDPs[id].inFlight[inFlightId];
        }
        if (err && unwritten?.length) {
            const kept = this.#keepForRetry(id, unwritten);
            if (kept) {
                // the reason for the system health of admin; the code says nothing to the user
                this.#keptError = (0, errors_1.formatError)(err).replace(` (code: ${DB_UNREACHABLE})`, '');
                // the other callbacks of a merged insert (#queueInsert) get the same error
                // object, but not the rows: they are kept with this one
                this.#keptErrors.add(err);
                // storeState answers with this error: a caller that sends the values again
                // would store them twice where the table has no unique key
                err = new Error(`${err.message}; ${kept} values are kept and written with the next write, do not send them again`, { cause: err });
            }
        }
        else if (err && this.#keptErrors.has(err)) {
            // rows of this flush were merged into an insert whose rows are kept (see above)
            err = new Error(`${err.message}; the values are kept and written with the next write, do not send them again`, {
                cause: err,
            });
        }
        else if (err) {
            // an SQL error: the same rows would fail again, they are lost
            this.#noteWriteFailed(id, err);
            this.#endKeptEpisode();
        }
        else if (this.#keptDropped) {
            // the database is back before the next warning was due: report the dropped rows now
            this.log.warn(`While the database was not reachable, ${this.#takeDroppedText()}`);
        }
        if (!err) {
            this.#writeFailed.delete(id);
            this.#endKeptEpisode();
        }
        return err;
    }
    /** Whether values are collected for a write window instead of written at once (#516, opt-in) */
    #writeWindowOn() {
        return this.config.dbtype === 'postgresql' && this.config.pgWriteWindow > 0;
    }
    /**
     * Write the buffers of all datapoints in one transaction, every `pgWriteWindow` ms (#516).
     *
     * The rows move to `inFlight` like in storeCached(), so reads still see them and the stop waits for them.
     * If the transaction fails, it is rolled back and every datapoint is written on its own, as without the
     * window, with the usual retry of the rows that could not be written. A datapoint with a bad row then
     * fails alone instead of taking the others along. The transaction counts as an insert for the connection
     * limit of the inserts; without a connection the rows are kept for the next write like every other insert.
     */
    #writeWindow() {
        if (this.#windowWriting) {
            // the transaction of the last window is still running: these rows go with the next one
            return;
        }
        if (!this.multiRequests) {
            // without parallel requests every write goes through the task queue
            this.storeCached();
            return;
        }
        const writes = [];
        for (const id in this.sqlDPs) {
            if (!Object.prototype.hasOwnProperty.call(this.sqlDPs, id) || !this.sqlDPs[id]?.list?.length) {
                continue;
            }
            const rows = this.sqlDPs[id].list;
            const inFlightId = `${id}_${Date.now()}_${Math.random()}`;
            this.sqlDPs[id].inFlight ||= {};
            this.sqlDPs[id].inFlight[inFlightId] = rows;
            this.sqlDPs[id].list = [];
            this.#releaseKept(id, inFlightId);
            this.#writesInFlight++;
            writes.push({ id, index: this.sqlDPs[id].index, inFlightId, rows });
        }
        if (!writes.length) {
            return;
        }
        this.#windowWriting = true;
        const startTime = Date.now();
        const writeEach = () => {
            this.#windowWriting = false;
            for (const write of writes) {
                // with the index taken when the rows were collected: the datapoint may be gone by now
                this._insertValuesIntoDB(write.rows, write.index, write.id, (err, unwritten) => {
                    this.#bufferWritten(write.id, write.inFlightId, err, unwritten);
                });
            }
        };
        let statements;
        try {
            statements = ['BEGIN'];
            for (const write of writes) {
                for (const group of (0, write_buffer_1.splitBatch)(write.rows)) {
                    statements.push(...this.sqlFuncs.insert(this.config.dbname, write.index, group));
                }
            }
            statements.push('COMMIT');
        }
        catch (e) {
            this.log.debug(`The write window cannot build its transaction, every datapoint is written on its own: ${e}`);
            writeEach();
            return;
        }
        this.borrowClientFromPool((err, client) => {
            if (err || !client) {
                this.returnClientToPool(client);
                this.#windowWriting = false;
                // like _insertValuesIntoDB(): the rows are kept for the next write, a failed connect is logged once
                const error = err || new Error('No client');
                if (error.code !== DB_UNREACHABLE) {
                    this.logConnectionError(error);
                }
                for (const write of writes) {
                    this.#bufferWritten(write.id, write.inFlightId, error, write.rows);
                }
                return;
            }
            const run = (i) => {
                if (i >= statements.length) {
                    this.returnClientToPool(client);
                    this.#windowWriting = false;
                    if (this.#isDebug()) {
                        let values = 0;
                        for (const write of writes) {
                            values += write.rows.length;
                        }
                        this.log.debug(`Wrote ${values} values of ${writes.length} datapoints in one transaction in ${Date.now() - startTime}ms`);
                    }
                    for (const write of writes) {
                        this.checkRetention(write.id);
                        this.#bufferWritten(write.id, write.inFlightId, null);
                    }
                    return;
                }
                this.#debugStatement(statements[i]);
                client.execute(statements[i], execErr => {
                    if (!execErr) {
                        run(i + 1);
                        return;
                    }
                    this.log.debug(`The transaction of the write window failed, every datapoint is written on its own: ${execErr}`);
                    if (client.isBroken()) {
                        // The server ended the session (e.g. FATAL 57P01), and with it the transaction: nothing
                        // to roll back, and a statement on the dead connection might never be answered
                        this.returnClientToPool(client);
                        writeEach();
                        return;
                    }
                    // the connection must not go back to the pool inside an aborted transaction
                    client.execute('ROLLBACK', () => {
                        this.returnClientToPool(client);
                        writeEach();
                    });
                });
            };
            run(0);
        }, Math.min(this.config.maxConnections, INSERT_CONNECTIONS));
    }
    pushValuesIntoDB(id, list, cb) {
        if (!list.length) {
            if (cb) {
                setImmediate(() => cb());
            }
            return;
        }
        if (!this.multiRequests) {
            this.#queueInsert(id, list, cb);
        }
        else {
            this._insertValuesIntoDB(list, this.sqlDPs[id].index, id, cb);
        }
    }
    /**
     * Queue the rows of a datapoint for the task queue (SQLite, or `multiRequests` off).
     *
     * A queued insert of the same datapoint takes the rows instead of a new task, so there is at most
     * one waiting insert per datapoint between two tasks that change data. That is why inserts do not
     * count for `MAX_TASKS`: with more than 100 datapoints, every flush of the buffers (every 10 minutes
     * and on stop) hit the limit and the values of the remaining datapoints were dropped (#587).
     *
     * The rows never join an insert that waits before a task changing data (a `delete`/`update`
     * message, a retention delete, a user query): they would be written before it, although they
     * arrived after it, and e.g. `deleteAll` would remove values that came in after the request.
     * Reading tasks (`select`) do not matter.
     *
     * @param id the datapoint
     * @param list the rows to write
     * @param cb the result of the write
     */
    #queueInsert(id, list, cb) {
        const index = this.sqlDPs[id].index;
        // from the end, up to the last task that changes data; the first task is being written while
        // the queue is locked, it must not grow
        for (let i = this.tasks.length - 1; i >= (this.lockTasks ? 1 : 0); i--) {
            const task = this.tasks[i];
            if (task.operation !== 'insert') {
                if (task.operation === 'select') {
                    continue;
                }
                break;
            }
            if (task.index === index) {
                task.list = task.list.concat(list);
                const previous = task.callback;
                // the rows of both are written together: the first callback gets the unwritten rows
                // of all of them (see processTasks), the second only the error
                task.callback = previous
                    ? (err, unwritten) => {
                        previous(err, unwritten);
                        cb?.(err);
                    }
                    : cb;
                return;
            }
        }
        this.tasks.push({ operation: 'insert', index, list, id, callback: cb });
        this.tasks.length === 1 && this.processTasks();
    }
    /**
     * Whether the task queue is full; queued inserts are not counted, see #queueInsert(). Every caller refuses its
     * request then, which is counted for the system health of admin.
     */
    #queueFull() {
        let count = 0;
        for (const task of this.tasks) {
            if (task.operation !== 'insert') {
                count++;
            }
        }
        if (count > MAX_TASKS) {
            this.#queueRefused = (0, health_1.noteQueueFull)(this.#queueRefused);
            return true;
        }
        return false;
    }
    /**
     * Start the next task of the queue.
     *
     * With a pause between the requests (`requestInterval`) after that pause, otherwise right away.
     * `setTimeout(fn, 0)` waits for the next timer tick, which is about 15 ms on Windows: with one
     * insert task per datapoint, flushing 600 datapoints took about 9 s of the 10 s `stopTimeout`
     * there, on top of the writes themselves.
     */
    #nextTask() {
        if (this.config.requestInterval) {
            setTimeout(() => this.processTasks(), this.config.requestInterval);
        }
        else {
            setImmediate(() => this.processTasks());
        }
    }
    processTasks() {
        if (this.lockTasks) {
            return this.log.debug('Tries to execute task, but last one not finished!');
        }
        this.lockTasks = true;
        if (this.tasks.length) {
            if (this.tasks[0].operation === 'query') {
                const taskQuery = this.tasks[0];
                this._executeQuery(taskQuery.query, this.tasks[0].id, err => {
                    taskQuery.callback?.(err);
                    this.tasks.shift();
                    this.lockTasks = false;
                    if (this.tasks.length) {
                        this.#nextTask();
                    }
                });
            }
            else if (this.tasks[0].operation === 'insert') {
                const taskInsert = this.tasks[0];
                const callbacks = [];
                if (taskInsert.callback) {
                    callbacks.push(taskInsert.callback);
                }
                for (let i = 1; i < this.tasks.length; i++) {
                    if (this.tasks[i].operation === 'insert') {
                        const _taskInsert = this.tasks[i];
                        if (taskInsert.index === _taskInsert.index) {
                            taskInsert.list = taskInsert.list.concat(_taskInsert.list);
                            if (_taskInsert.callback) {
                                callbacks.push(_taskInsert.callback);
                            }
                            this.tasks.splice(i, 1);
                            i--;
                        }
                    }
                    else if (this.tasks[i].operation !== 'select') {
                        // the same rule as in #queueInsert(): rows that came after e.g. `deleteAll` are written after it
                        break;
                    }
                }
                this._insertValuesIntoDB(this.tasks[0].list, this.tasks[0].index, this.tasks[0].id, (err, unwritten) => {
                    // the lists of all merged tasks were written together: the first callback gets the
                    // unwritten rows of all of them, the others only the error
                    callbacks.forEach((cb, i) => cb(err, i ? undefined : unwritten));
                    this.tasks.shift();
                    this.lockTasks = false;
                    if (this.tasks.length) {
                        this.#nextTask();
                    }
                });
            }
            else if (this.tasks[0].operation === 'select') {
                const taskSelect = this.tasks[0];
                this.#getDataFromDB(taskSelect.query, taskSelect.options, (err, rows) => {
                    taskSelect.callback?.(err, rows);
                    this.tasks.shift();
                    this.lockTasks = false;
                    if (this.tasks.length) {
                        this.#nextTask();
                    }
                });
            }
            else if (this.tasks[0].operation === 'userQuery') {
                const taskUserQuery = this.tasks[0];
                this._userQuery(taskUserQuery.msg, () => {
                    this.tasks.shift();
                    this.lockTasks = false;
                    if (this.tasks.length) {
                        this.#nextTask();
                    }
                });
            }
            else if (this.tasks[0].operation === 'delete') {
                const taskDelete = this.tasks[0];
                this._checkRetention(taskDelete.query, () => {
                    this.tasks.shift();
                    this.lockTasks = false;
                    if (this.tasks.length) {
                        this.#nextTask();
                    }
                });
            }
            else {
                this.log.error(`unknown task: ${this.tasks[0].operation}`);
                this.tasks[0].callback?.('Unknown task');
                this.tasks.shift();
                this.lockTasks = false;
                if (this.tasks.length) {
                    this.#nextTask();
                }
            }
        }
    }
    // may be it is required to cache all the data in memory
    getId(id, type, cb) {
        let query = this.sqlFuncs.getIdSelect(this.config.dbname, id);
        this.#debugStatement(query);
        this.borrowClientFromPool((err, client) => {
            if (err || !client) {
                this.returnClientToPool(client);
                cb?.(err || new Error('No client'), id);
                return;
            }
            client.execute(query, (err, rows /* , fields */) => {
                if (!this.sqlDPs[id]) {
                    this.returnClientToPool(client);
                    cb?.(new Error(`ID ${id} no longer active`), id);
                    return;
                }
                if (err) {
                    this.returnClientToPool(client);
                    this.log.error(`Cannot select ${(0, statement_1.statementToString)(query)}: ${err}`);
                    cb?.(err, id);
                    return;
                }
                // the lookup can also return the row of an ID that differs only in case (#588)
                const row = (0, names_1.pickRowByName)(rows, id);
                if (!row) {
                    if (type !== null && type !== undefined) {
                        // insert
                        query = this.sqlFuncs.getIdInsert(this.config.dbname, id, type);
                        this.#debugStatement(query);
                        client.execute(query, (err /* , rows, fields */) => {
                            if (err) {
                                this.returnClientToPool(client);
                                this.log.error(`Cannot insert ${(0, statement_1.statementToString)(query)}: ${err}`);
                                cb?.(err, id);
                            }
                            else {
                                query = this.sqlFuncs.getIdSelect(this.config.dbname, id);
                                this.#debugStatement(query);
                                client.execute(query, (err, rows /* , fields */) => {
                                    this.returnClientToPool(client);
                                    const row = (0, names_1.pickRowByName)(rows, id);
                                    if (!this.sqlDPs[id]) {
                                        // disabled or deleted while the row was created
                                        cb?.(new Error(`ID ${id} no longer active`), id);
                                    }
                                    else if (err) {
                                        this.log.error(`Cannot select ${(0, statement_1.statementToString)(query)}: ${err}`);
                                        cb?.(err, id);
                                    }
                                    else if (row) {
                                        this.sqlDPs[id].index = row.id;
                                        this.sqlDPs[id].type = row.type;
                                        cb?.(null, id);
                                    }
                                    else {
                                        this.log.error(`No result for select ${(0, statement_1.statementToString)(query)}: after insert`);
                                        cb?.(new Error(`No result for select ${(0, statement_1.statementToString)(query)}: after insert`), id);
                                    }
                                });
                            }
                        });
                    }
                    else {
                        this.returnClientToPool(client);
                        cb?.(new Error('id not found'), id);
                    }
                }
                else {
                    this.sqlDPs[id].index = row.id;
                    if (row.type === null || typeof row.type !== 'number') {
                        this.sqlDPs[id].type = type === null ? 1 : type; // default string
                        const query = this.sqlFuncs.getIdUpdate(this.config.dbname, this.sqlDPs[id].index, this.sqlDPs[id].type);
                        this.#debugStatement(query);
                        client.execute(query, err => {
                            this.returnClientToPool(client);
                            if (err) {
                                this.log.error(`error updating history config for ${id} to pin datatype: ${(0, statement_1.statementToString)(query)}: ${err}`);
                            }
                            else {
                                this.log.info(`changed history configuration to pin detected datatype for ${id}`);
                            }
                            cb?.(null, id);
                        });
                    }
                    else {
                        this.returnClientToPool(client);
                        this.sqlDPs[id].type = row.type;
                        cb?.(null, id);
                    }
                }
            });
        });
    }
    // may be it is required to cache all the data in memory
    getFrom(_from, cb) {
        // const sources    = (this.config.dbtype !== 'postgresql' ? (this.config.dbname + '.') : '') + 'sources';
        let query = this.sqlFuncs.getFromSelect(this.config.dbname, _from);
        this.#debugStatement(query);
        this.borrowClientFromPool((err, client) => {
            if (err || !client) {
                this.returnClientToPool(client);
                return cb?.(err || new Error('No client'), _from);
            }
            client.execute(query, (err, rows /* , fields */) => {
                if (err) {
                    this.returnClientToPool(client);
                    this.log.error(`Cannot select ${(0, statement_1.statementToString)(query)}: ${err}`);
                    return cb?.(err, _from);
                }
                // the lookup can also return the row of a source that differs only in case (#588)
                const row = (0, names_1.pickRowByName)(rows, _from);
                if (!row) {
                    // insert
                    query = this.sqlFuncs.getFromInsert(this.config.dbname, _from);
                    this.#debugStatement(query);
                    client.execute(query, err => {
                        if (err) {
                            this.returnClientToPool(client);
                            this.log.error(`Cannot insert ${(0, statement_1.statementToString)(query)}: ${err}`);
                            return cb?.(err, _from);
                        }
                        query = this.sqlFuncs.getFromSelect(this.config.dbname, _from);
                        this.#debugStatement(query);
                        client.execute(query, (err, rows /* , fields */) => {
                            this.returnClientToPool(client);
                            const row = (0, names_1.pickRowByName)(rows, _from);
                            if (err || !row) {
                                this.log.error(`Cannot select ${(0, statement_1.statementToString)(query)}: ${err}`);
                                return cb?.(err, _from);
                            }
                            this.from[_from] = row.id;
                            cb?.(null, _from);
                        });
                    });
                }
                else {
                    this.returnClientToPool(client);
                    this.from[_from] = row.id;
                    cb?.(null, _from);
                }
            });
        });
    }
    getOneCachedData(id, options, cache) {
        if (this.sqlDPs[id]) {
            let anyInflight = false;
            let res = [];
            for (const inFlightId in this.sqlDPs[id].inFlight) {
                this.log.debug(`getOneCachedData: add ${this.sqlDPs[id].inFlight[inFlightId].length} inFlight datapoints for ${options.id}`);
                res = res.concat(this.sqlDPs[id].inFlight[inFlightId]);
                anyInflight ||= !!this.sqlDPs[id].inFlight[inFlightId].length;
            }
            res = res.concat(this.sqlDPs[id].list);
            // todo can be optimized
            if (res) {
                let iProblemCount = 0;
                let vLast = null;
                for (let i = res.length - 1; i >= 0; i--) {
                    if (!res[i] || !res[i].state) {
                        iProblemCount++;
                        continue;
                    }
                    if (options.start && res[i].state.ts < options.start) {
                        // add one before start
                        cache.unshift({ ...res[i].state });
                        break;
                    }
                    else if (res[i].state.ts > options.end) {
                        // add one after end
                        vLast = res[i].state;
                        continue;
                    }
                    if (vLast) {
                        cache.unshift({ ...vLast });
                        vLast = null;
                    }
                    cache.unshift({ ...res[i].state });
                    if (options.returnNewestEntries &&
                        options.count &&
                        cache.length >= options.count &&
                        (options.aggregate === 'onchange' || !options.aggregate || options.aggregate === 'none')) {
                        break;
                    }
                }
                if (iProblemCount) {
                    this.log.warn(`getOneCachedData: got null states ${iProblemCount} times for ${options.id}`);
                }
                this.log.debug(`getOneCachedData: got ${res.length} datapoints for ${options.id}`);
                return anyInflight;
            }
            this.log.debug(`getOneCachedData: datapoints for ${options.id} do not yet exist`);
        }
        return false;
    }
    getCachedData(options, callback) {
        const cache = [];
        let anyInflight = false;
        if (options.id) {
            anyInflight = this.getOneCachedData(options.id, options, cache);
        }
        else {
            for (const id in this.sqlDPs) {
                if (Object.prototype.hasOwnProperty.call(this.sqlDPs, id)) {
                    anyInflight ||= this.getOneCachedData(id, options, cache);
                }
            }
        }
        let earliestTs = null;
        for (let c = 0; c < cache.length; c++) {
            if (typeof cache[c].ts === 'string') {
                cache[c].ts = parseInt(cache[c].ts, 10);
            }
            if (this.common?.loglevel === 'debug') {
                cache[c].date = new Date(cache[c].ts);
            }
            if (options.ack) {
                cache[c].ack = !!cache[c].ack;
            }
            if (typeof cache[c].val === 'number' && isFinite(cache[c].val) && options.round) {
                cache[c].val = Math.round(cache[c].val * options.round) / options.round;
            }
            if (options.id && this.sqlDPs[options.id] && this.sqlDPs[options.id].type === 2) {
                // 2 === boolean
                cache[c].val = !!cache[c].val;
            }
            if (options.addId && !cache[c].id && options.id) {
                cache[c].id = options.id;
            }
            if (earliestTs === null || cache[c].ts < earliestTs) {
                earliestTs = cache[c].ts;
            }
        }
        // options.length = cache.length;
        callback(cache, !!options.returnNewestEntries && !!options.count && cache.length >= options.count, anyInflight, earliestTs);
    }
    #getDataFromDB(query, options, callback) {
        this.#debugStatement(query);
        this.borrowClientFromPool((err, client) => {
            if (err || !client) {
                this.returnClientToPool(client);
                callback?.(err || new Error('No client'));
                return;
            }
            client.execute(query, (err, rows /* , fields */) => {
                this.returnClientToPool(client);
                if (!err && rows) {
                    this.#normalizeRows(rows, options);
                }
                callback?.(err, rows);
            });
        });
    }
    /**
     * Prepare the rows of a history read in place: numeric `ts`, `date` for the debug log, `ack` as boolean,
     * rounding, boolean values of boolean datapoints and `id` for `addId`. The buffered and the streamed
     * read use the same code, so both deliver the same rows.
     *
     * @param rows rows as the driver returned them
     * @param options options of the read
     */
    #normalizeRows(rows, options) {
        const isDebug = this.common?.loglevel === 'debug';
        const isBoolean = !!(options.id && this.sqlDPs[options.id] && this.sqlDPs[options.id].type === 2);
        for (let c = 0; c < rows.length; c++) {
            if (typeof rows[c].ts === 'string') {
                rows[c].ts = parseInt(rows[c].ts, 10);
            }
            if (isDebug) {
                rows[c].date = new Date(rows[c].ts);
            }
            if (options.ack) {
                rows[c].ack = !!rows[c].ack;
            }
            if (typeof rows[c].val === 'number' && isFinite(rows[c].val) && options.round) {
                rows[c].val = Math.round(rows[c].val * options.round) / options.round;
            }
            if (isBoolean) {
                // 2 === boolean
                rows[c].val = !!rows[c].val;
            }
            if (options.addId && !rows[c].id && options.id) {
                rows[c].id = options.id;
            }
        }
    }
    /**
     * Whether an aggregated read of one datapoint can be streamed from PostgreSQL instead of buffered (#516).
     *
     * The query of an aggregated read with a start returns every row in one `ORDER BY ts`, with at most one
     * row before the start and one after the end. Fed batch by batch, `aggregation()` then produces exactly
     * what it produces for the whole array, because all its state lives in the options. Values from the RAM
     * cache would have to be merged in by time, so a read with cached values stays buffered.
     *
     * `integralTotal` stays buffered: `aggregation()` adds a row from far before the start at the end of the
     * call that contains it, and `integralTotal` keeps one series in the order the rows were added.
     *
     * @param options options of the read
     * @param cachedValues number of values of this datapoint in the RAM cache
     * @param includesInFlightData whether values are being written right now
     */
    #canStream(options, cachedValues, includesInFlightData) {
        return (this.config.dbtype === 'postgresql' &&
            this.multiRequests &&
            !this.streamingUnavailable &&
            !!options.start &&
            !cachedValues &&
            !includesInFlightData &&
            !!options.aggregate &&
            options.aggregate !== 'none' &&
            options.aggregate !== 'onchange' &&
            options.aggregate !== 'integralTotal');
    }
    /**
     * Aggregated read of one datapoint, streamed from PostgreSQL in batches of `STREAM_BATCH_SIZE` rows, so the
     * memory of the adapter does not grow with the requested range (#516). Each batch is folded into the
     * aggregation right away. The answer is the one `sendResponse()` builds for the whole array.
     *
     * @param table table of the datapoint
     * @param options options of the read
     * @param msg the request
     * @param startTime when the request arrived
     * @param debugLog whether to log the aggregation steps
     * @param logId prefix of the debug log
     * @param readBuffered the buffered read, used when the driver cannot stream
     */
    #getAggregatedDataStreamed(table, options, msg, startTime, debugLog, logId, readBuffered) {
        const query = this.sqlFuncs.getHistory(this.config.dbname, table, options);
        if (typeof query !== 'string') {
            readBuffered();
            return;
        }
        this.#debugStatement(query);
        // like sendResponse(): the step of the request, before initAggregate() calculates one
        const responseStep = options.step || 0;
        const log = debugLog ? (text) => this.log.debug(`${logId}: ${text}`) : undefined;
        // Initialized with the first batch: if the driver cannot stream, `options` stays untouched for the buffered read
        let aggOptions;
        let rowCount = 0;
        let batches = 0;
        // An exception must not escape into the callback of the cursor: the connection would never be returned
        let aggError = null;
        this.borrowClientFromPool((err, client) => {
            if (err || !client) {
                this.returnClientToPool(client);
                (0, aggregate_1.sendResponse)(this, msg, options.id, options, (err || new Error('No client')).toString(), startTime);
                return;
            }
            client.executeStreamed(query, STREAM_BATCH_SIZE, rows => {
                if (aggError) {
                    return;
                }
                try {
                    aggOptions ??= (0, aggregate_1.initAggregate)(options, options.id, undefined, log);
                    this.#normalizeRows(rows, options);
                    rowCount += rows.length;
                    batches++;
                    (0, aggregate_1.aggregation)(aggOptions, rows);
                }
                catch (e) {
                    aggError = e instanceof Error ? e : new Error(String(e));
                }
            }, (streamErr, streamed) => {
                this.returnClientToPool(client);
                if (!streamed) {
                    if (!streamErr) {
                        // pg-native, or pg-cursor is not installed: that does not change while the adapter runs
                        this.streamingUnavailable = true;
                        this.log.debug('PostgreSQL reads are not streamed: pg-native is used or pg-cursor is missing');
                    }
                    readBuffered();
                    return;
                }
                if (streamErr || aggError) {
                    (0, aggregate_1.sendResponse)(this, msg, options.id, options, (streamErr || aggError).toString(), startTime);
                    return;
                }
                if (!aggOptions) {
                    // no rows: the same "No Data" answer as for an empty buffered read
                    (0, aggregate_1.sendResponse)(this, msg, options.id, options, [], startTime);
                    return;
                }
                try {
                    (0, aggregate_1.finishAggregation)(aggOptions);
                    const result = aggOptions.result;
                    this.log.debug(`Send after aggregation (streamed in ${batches} batches): ${result.length} of: ${rowCount} in: ${Date.now() - startTime}ms`);
                    this.sendTo(msg.from, msg.command, { result, step: responseStep, sessionId: options.sessionId }, msg.callback);
                }
                catch (e) {
                    (0, aggregate_1.sendResponse)(this, msg, options.id, options, e.toString(), startTime);
                }
            });
        });
    }
    /**
     * Whether PostgreSQL prepares an aggregated read of one numeric datapoint (#516, opt-in). The other
     * aggregates need every value of an interval (`count` its number of rows) and stay with the adapter.
     *
     * @param options options of the read
     * @param type storage type of the datapoint
     * @param cachedValues number of values of this datapoint in the RAM cache
     * @param includesInFlightData whether values are being written right now
     */
    #canAggregateInDatabase(options, type, cachedValues, includesInFlightData) {
        return (this.config.dbtype === 'postgresql' &&
            this.config.pgAggregateInDatabase &&
            // without parallel requests every read goes through the task queue
            this.multiRequests &&
            !!this.sqlFuncs?.getAggregatedHistory &&
            // 0 === number
            type === 0 &&
            options.index !== null &&
            !!options.start &&
            !!options.end &&
            !cachedValues &&
            !includesInFlightData &&
            DB_AGGREGATES.includes(options.aggregate));
    }
    /**
     * Aggregated read of one numeric datapoint, prepared by PostgreSQL (#516): the database sends a few rows
     * per interval instead of all of them (see getAggregatedHistory() in lib/postgresql.ts), and
     * `aggregation()` and `finishAggregation()` calculate the answer from them as for every other read.
     * If the database cannot answer, the read goes the usual way.
     *
     * @param table table of the datapoint
     * @param options options of the read
     * @param msg the request
     * @param startTime when the request arrived
     * @param debugLog whether to log the aggregation steps
     * @param logId prefix of the debug log
     * @param readInAdapter the usual read, used when the database cannot answer
     */
    #getAggregatedDataInDatabase(table, options, msg, startTime, debugLog, logId, readInAdapter) {
        // like sendResponse(): the step of the request, before initAggregate() calculates one
        const responseStep = options.step || 0;
        const log = debugLog ? (text) => this.log.debug(`${logId}: ${text}`) : undefined;
        let aggOptions;
        let query;
        try {
            // On a copy: if the database cannot answer, the usual read starts from the untouched options
            aggOptions = (0, aggregate_1.initAggregate)({ ...options }, options.id, undefined, log);
            query = this.sqlFuncs.getAggregatedHistory(this.config.dbname, table, {
                index: options.index,
                start: aggOptions.start,
                end: aggOptions.end,
                step: aggOptions.step,
                aggregate: aggOptions.aggregate,
                round: options.round,
                intervalBorders: aggOptions.timeIntervals ? aggOptions.intervalBorders : undefined,
            });
        }
        catch {
            // the usual read answers the same request with its own error
            readInAdapter();
            return;
        }
        this.#debugStatement(query);
        this.borrowClientFromPool((err, client) => {
            if (err || !client) {
                this.returnClientToPool(client);
                readInAdapter();
                return;
            }
            client.execute(query, (execErr, rows) => {
                this.returnClientToPool(client);
                if (execErr || !rows) {
                    // a lost connection is reported by the usual read, which meets it too
                    if (!(0, errors_1.isConnectionError)(execErr)) {
                        this.#warnDbAggregate(logId, execErr || new Error('No rows'));
                    }
                    readInAdapter();
                    return;
                }
                if (!rows.length) {
                    // the same "No Data" answer as for an empty buffered read
                    (0, aggregate_1.sendResponse)(this, msg, options.id, options, [], startTime);
                    return;
                }
                try {
                    const { data, stored } = PostgreSQL.toAggregationInput(rows, aggOptions.aggregate);
                    // stored values are prepared like the rows of every other read
                    this.#normalizeRows(stored, options);
                    (0, aggregate_1.aggregation)(aggOptions, data);
                    (0, aggregate_1.finishAggregation)(aggOptions);
                    const result = aggOptions.result;
                    this.log.debug(`Send after aggregation (in the database): ${result.length} of: ${rows.length} rows in: ${Date.now() - startTime}ms`);
                    this.sendTo(msg.from, msg.command, { result, step: responseStep, sessionId: options.sessionId }, msg.callback);
                }
                catch (e) {
                    this.#warnDbAggregate(logId, e);
                    readInAdapter();
                }
            });
        });
    }
    /** The last warning that PostgreSQL could not aggregate, see #warnDbAggregate() */
    #dbAggregateWarning = null;
    /**
     * Warn that PostgreSQL could not aggregate a read, without flooding the log: an error that comes back for
     * every read (e.g. an old PostgreSQL version) is warned once and then once an hour, like
     * logConnectionError(); repetitions in between go to debug.
     *
     * @param logId prefix of the log line
     * @param err why the database could not aggregate
     */
    #warnDbAggregate(logId, err) {
        const text = `PostgreSQL could not aggregate, the adapter does: ${(0, errors_1.formatError)(err)}`;
        const now = Date.now();
        if (this.#dbAggregateWarning?.text === text && now - this.#dbAggregateWarning.ts < REPEATED_ERROR_INTERVAL) {
            this.log.debug(`${logId}: ${text}`);
            return;
        }
        this.#dbAggregateWarning = { text, ts: now };
        this.log.warn(`${logId}: ${text}`);
    }
    getDataFromDB(table, options, callback) {
        const query = this.sqlFuncs.getHistory(this.config.dbname, table, options);
        this.#debugStatement(query);
        if (!this.multiRequests) {
            if (this.#queueFull()) {
                this.log.error(`Cannot queue new requests, because more than ${MAX_TASKS}`);
                callback?.(new Error(`Cannot queue new requests, because more than ${MAX_TASKS}`));
            }
            else {
                this.tasks.push({ operation: 'select', query, options, callback });
                if (this.tasks.length === 1) {
                    this.processTasks();
                }
            }
        }
        else {
            this.#getDataFromDB(query, options, callback);
        }
    }
    getCounterDataFromDB(options, callback) {
        const query = this.sqlFuncs.getCounterDiff(this.config.dbname, options);
        this.#debugStatement(query);
        if (!this.multiRequests) {
            if (this.#queueFull()) {
                const error = `Cannot queue new requests, because more than ${MAX_TASKS}`;
                this.log.error(error);
                callback?.(new Error(error));
            }
            else {
                this.tasks.push({ operation: 'select', query, options, callback });
                if (this.tasks.length === 1) {
                    this.processTasks();
                }
            }
        }
        else {
            this.#getDataFromDB(query, options, callback);
        }
    }
    /**
     * Answer `aggregate` or `lastChange` of the shared catalog of sendTo commands (family history): computed from the
     * stored values, read with the own `getHistory` (as a message to this instance, so getHistory stays as it is)
     */
    async answerStandard(msg, command) {
        const answer = await command(msg.message, {
            read: (0, standardHistory_1.readThroughGetHistory)(message => this.sendToAsync(this.namespace, 'getHistory', message, { timeout: STANDARD_TIMEOUT })),
            unit: async (id) => (await this.getForeignObjectAsync(id))?.common?.unit,
        });
        if (msg.callback) {
            this.sendTo(msg.from, msg.command, answer, msg.callback);
        }
    }
    getCounterDiff(msg) {
        const id = msg.message?.id;
        const opts = msg.message?.options || {};
        const start = opts.start ? (0, messages_1.toTimestamp)(opts.start) : 0;
        const end = opts.end ? (0, messages_1.toTimestamp)(opts.end) : Date.now() + 5000000;
        if (!(0, messages_1.isId)(id) || start === undefined || end === undefined) {
            this.sendTo(msg.from, msg.command, { result: [], step: null, error: `Invalid call: ${JSON.stringify(msg.message)}` }, msg.callback);
        }
        else if (!this.sqlDPs[id]) {
            this.sendTo(msg.from, msg.command, { result: [], step: null, error: 'Not enabled' }, msg.callback);
        }
        else {
            if (!this.sqlFuncs.getCounterDiff) {
                this.sendTo(msg.from, msg.command, { result: [], step: null, error: 'Counter option is not enabled for this type of SQL' }, msg.callback);
            }
            else {
                const options = { id, start, end, index: this.sqlDPs[id].index };
                this.getCounterDataFromDB(options, (err, data) => (0, aggregate_1.sendResponseCounter)(this, msg, options, err?.toString() || data || []));
            }
        }
    }
    getHistorySql(msg) {
        const startTime = Date.now();
        if (!msg.message?.options) {
            return this.sendTo(msg.from, msg.command, {
                error: 'Invalid call. No options for getHistory provided',
            }, msg.callback);
        }
        // callers send this either as a real boolean/number or as a string
        let ignoreNull;
        if (msg.message.options.ignoreNull === true || msg.message.options.ignoreNull === 'true') {
            ignoreNull = true; // include nulls and replace them with the last value
        }
        else if (msg.message.options.ignoreNull === 0 || msg.message.options.ignoreNull === '0') {
            ignoreNull = 0; // include nulls and replace them with 0
        }
        else {
            ignoreNull = false; // include nulls
        }
        if (msg.message.id !== '*' && !(0, messages_1.isId)(msg.message.id)) {
            return this.sendTo(msg.from, msg.command, { result: [], step: null, error: `Invalid call: ID missing in ${JSON.stringify(msg.message)}` }, msg.callback);
        }
        const logId = (msg.message.id ? msg.message.id : 'all') + Date.now() + Math.random();
        const options = {
            id: msg.message.id === '*' ? null : msg.message.id,
            start: msg.message.options.start,
            end: msg.message.options.end || Date.now() + 5000000,
            step: parseInt(msg.message.options.step, 10) || undefined,
            count: parseInt(msg.message.options.count, 10),
            ignoreNull,
            aggregate: msg.message.options.aggregate || 'average', // One of: max, min, average, total, none, on-change
            limit: parseInt(msg.message.options.limit, 10) || parseInt(msg.message.options.count, 10) || 2000,
            from: msg.message.options.from || false,
            q: msg.message.options.q || false,
            ack: msg.message.options.ack || false,
            addId: msg.message.options.addId || false,
            sessionId: msg.message.options.sessionId,
            returnNewestEntries: msg.message.options.returnNewestEntries || false,
            percentile: msg.message.options.aggregate === 'percentile'
                ? parseInt(msg.message.options.percentile, 10) || 50
                : undefined,
            quantile: msg.message.options.aggregate === 'quantile'
                ? parseFloat(msg.message.options.quantile) || 0.5
                : undefined,
            integralUnit: msg.message.options.aggregate === 'integral'
                ? parseInt(msg.message.options.integralUnit, 10) || 60
                : undefined,
            integralInterpolation: msg.message.options.aggregate === 'integral'
                ? msg.message.options.integralInterpolation || 'none'
                : null,
            removeBorderValues: msg.message.options.removeBorderValues || false,
            // ID in database
            index: msg.message.id === '*' ? null : this.sqlDPs[msg.message.id]?.index || null,
        };
        this.log.debug(`${logId} getHistory message: ${JSON.stringify(msg.message)}`);
        if (!options.count || isNaN(options.count)) {
            if (options.aggregate === 'none' || options.aggregate === 'onchange') {
                options.count = options.limit;
            }
            else {
                options.count = 500;
            }
        }
        // `new Date()` never throws: an unparsable date gave NaN, which reached the database as `ts >= NaN`.
        // A numeric string ("1700000000000") is a timestamp too - as a date it is NaN as well.
        if (options.start) {
            options.start = (0, messages_1.toTimestamp)(options.start);
            if (options.start === undefined) {
                return this.sendTo(msg.from, msg.command, {
                    error: `Invalid call. Start date ${JSON.stringify(msg.message.options.start)} is not a valid date`,
                }, msg.callback);
            }
        }
        options.end = (0, messages_1.toTimestamp)(options.end);
        if (options.end === undefined) {
            return this.sendTo(msg.from, msg.command, { error: `Invalid call. End date ${JSON.stringify(msg.message.options.end)} is not a valid date` }, msg.callback);
        }
        if (options.count < 0 || options.limit < 0) {
            return this.sendTo(msg.from, msg.command, { error: `Invalid call. count and limit must not be negative` }, msg.callback);
        }
        // The client can send the borders of the intervals itself, e.g. the local days of a chart: a fixed step does
        // not fit a day with 23 or 25 hours. The database must then be read for exactly the range they cover.
        const intervalBorders = (0, aggregate_1.parseIntervalBorders)(msg.message.options.intervalBorders, options.limit);
        if (intervalBorders) {
            options.intervalBorders = intervalBorders;
            options.start = intervalBorders[0];
            options.end = intervalBorders[intervalBorders.length - 1];
        }
        if (!options.start && options.count) {
            options.returnNewestEntries = true;
        }
        if (options.id && this.aliasMap[options.id]) {
            options.id = this.aliasMap[options.id];
        }
        // "Round real to" of the datapoint, which normalizeCustomConfig() defaults to the one of the instance.
        // It rounds what is read and leaves the stored values as they are, like the setting of the instance.
        const configuredRound = (options.id ? this.sqlDPs[options.id]?.config?.round : undefined) ?? this.config.round ?? undefined;
        if (msg.message.options.round !== null &&
            msg.message.options.round !== undefined &&
            msg.message.options.round !== '') {
            msg.message.options.round = parseInt(msg.message.options.round, 10);
            if (!isFinite(msg.message.options.round) || msg.message.options.round < 0) {
                options.round = configuredRound;
            }
            else {
                options.round = Math.pow(10, parseInt(msg.message.options.round, 10));
            }
        }
        else {
            options.round = configuredRound;
        }
        if (options.aggregate === 'percentile' && (options.percentile < 0 || options.percentile > 100)) {
            this.log.error(`Invalid percentile value: ${options.percentile}, use 50 as default`);
            options.percentile = 50;
        }
        if (options.aggregate === 'quantile' && (options.quantile < 0 || options.quantile > 1)) {
            this.log.error(`Invalid quantile value: ${options.quantile}, use 0.5 as default`);
            options.quantile = 0.5;
        }
        if (options.aggregate === 'integral' &&
            (typeof options.integralUnit !== 'number' || options.integralUnit <= 0)) {
            this.log.error(`Invalid integralUnit value: ${options.integralUnit}, use 60s as default`);
            options.integralUnit = 60;
        }
        if (options.id) {
            this.sqlDPs[options.id] ||= {};
        }
        const debugLog = !!((options.id && this.sqlDPs[options.id]?.config?.enableDebugLogs) ||
            this.config.enableDebugLogs);
        if (options.start > options.end) {
            const _end = options.end;
            options.end = options.start;
            options.start = _end;
        }
        if (!options.start && !options.count) {
            options.start = Date.now() - 86400000; // - 1 day
        }
        if (debugLog) {
            this.log.debug(`${logId} getHistory options final: ${JSON.stringify(options)}`);
        }
        if (options.id && this.sqlDPs[options.id].type === undefined && this.sqlDPs[options.id].dbType !== undefined) {
            const storageType = this.sqlDPs[options.id].config?.storageType;
            if (storageType) {
                if (storageTypes.indexOf(storageType) === this.sqlDPs[options.id].dbType) {
                    if (debugLog) {
                        this.log.debug(`${logId} For getHistory for id ${options.id}: Type empty, use storageType dbType ${this.sqlDPs[options.id].dbType}`);
                    }
                    this.sqlDPs[options.id].type = this.sqlDPs[options.id].dbType;
                }
            }
            else {
                if (debugLog) {
                    this.log.debug(`${logId} For getHistory for id ${options.id}: Type empty, use dbType ${this.sqlDPs[options.id].dbType}`);
                }
                this.sqlDPs[options.id].type = this.sqlDPs[options.id].dbType;
            }
        }
        if (options.id && this.sqlDPs[options.id].index === undefined) {
            // read or create in DB
            return this.getId(options.id, null, err => {
                if (err) {
                    // a datapoint that was never logged, e.g. a chart asks for it: no reason to warn
                    if (err.message === 'id not found') {
                        this.log.debug(`No history for "${options.id}": it was never logged`);
                    }
                    else {
                        this.log.warn(`Cannot get index of "${options.id}": ${err}`);
                    }
                    (0, aggregate_1.sendResponse)(this, msg, options.id, options, [], startTime);
                }
                else {
                    this.getHistorySql(msg);
                }
            });
        }
        if (options.id && this.sqlDPs[options.id].type === undefined) {
            this.log.warn(`For getHistory for id "${options.id}": Type empty. Need to write data first. Index = ${this.sqlDPs[options.id].index}`);
            (0, aggregate_1.sendResponse)(this, msg, options.id, options, 'Please wait till next data record is logged and reload.', startTime);
            return;
        }
        // if specific id requested
        if (options.id) {
            const type = this.sqlDPs[options.id].type;
            options.index = this.sqlDPs[options.id].index;
            this.getCachedData(options, (cacheData, isFull, includesInFlightData, earliestTs) => {
                if (debugLog) {
                    this.log.debug(`${logId} after getCachedData: length = ${cacheData.length}, isFull=${isFull}`);
                }
                // if all data read
                if (isFull &&
                    cacheData.length &&
                    (options.aggregate === 'onchange' || !options.aggregate || options.aggregate === 'none')) {
                    cacheData.sort(sortByTs);
                    if (options.count && cacheData.length > options.count && options.aggregate === 'none') {
                        cacheData.splice(0, cacheData.length - options.count);
                        if (debugLog) {
                            this.log.debug(`${logId} cut cacheData to ${options.count} values`);
                        }
                    }
                    this.log.debug(`${logId} Send: ${cacheData.length} values in: ${Date.now() - startTime}ms`);
                    this.sendTo(msg.from, msg.command, {
                        result: cacheData,
                        step: null,
                        error: null,
                    }, msg.callback);
                }
                else {
                    const readBuffered = () => {
                        const origEnd = options.end;
                        if (includesInFlightData && earliestTs) {
                            options.end = earliestTs;
                        }
                        // if not all data read
                        this.getDataFromDB(dbNames[type], options, (err, data) => {
                            if (!err && data) {
                                options.end = origEnd;
                                if (options.aggregate === 'none' && options.count && options.returnNewestEntries) {
                                    cacheData = cacheData.reverse();
                                    data = cacheData.concat(data);
                                }
                                else {
                                    data = data.concat(cacheData);
                                }
                                if (debugLog) {
                                    this.log.debug(`${logId} after getDataFromDB: length = ${data.length}`);
                                }
                                if (options.count &&
                                    data.length > options.count &&
                                    options.aggregate === 'none' &&
                                    !options.returnNewestEntries) {
                                    if (options.start) {
                                        for (let i = 0; i < data.length; i++) {
                                            if (data[i].ts < options.start) {
                                                data.splice(i, 1);
                                                i--;
                                            }
                                            else {
                                                break;
                                            }
                                        }
                                    }
                                    data.splice(options.count);
                                    if (debugLog) {
                                        this.log.debug(`${logId} pre-cut data to ${options.count} oldest values`);
                                    }
                                }
                                data.sort(sortByTs);
                            }
                            try {
                                (0, aggregate_1.sendResponse)(this, msg, options.id, options, err?.toString() || data || [], startTime, debugLog ? logId : undefined);
                            }
                            catch (e) {
                                (0, aggregate_1.sendResponse)(this, msg, options.id, options, e.toString(), startTime);
                            }
                        });
                    };
                    const readInAdapter = () => {
                        if (this.#canStream(options, cacheData.length, includesInFlightData)) {
                            this.#getAggregatedDataStreamed(dbNames[type], options, msg, startTime, debugLog, logId, readBuffered);
                        }
                        else {
                            readBuffered();
                        }
                    };
                    if (this.#canAggregateInDatabase(options, type, cacheData.length, includesInFlightData)) {
                        this.#getAggregatedDataInDatabase(dbNames[type], options, msg, startTime, debugLog, logId, readInAdapter);
                    }
                    else {
                        readInAdapter();
                    }
                }
            });
        }
        else {
            // if all IDs requested
            let rows = [];
            // set before the reads: without a connection they fail at once, and each of them sent an answer
            let count = dbNames.length;
            let firstError = null;
            this.getCachedData(options, (cacheData, isFull, includesInFlightData, earliestTs) => {
                if (isFull && cacheData.length) {
                    cacheData.sort(sortByTs);
                    (0, aggregate_1.sendResponse)(this, msg, '', options, cacheData, startTime, debugLog ? logId : undefined);
                }
                else {
                    if (includesInFlightData && earliestTs) {
                        options.end = earliestTs;
                    }
                    for (let db = 0; db < dbNames.length; db++) {
                        this.getDataFromDB(dbNames[db], options, (err, data) => {
                            firstError ||= err;
                            if (data) {
                                rows = rows.concat(data);
                            }
                            if (!--count) {
                                if (firstError && rows.length) {
                                    this.log.warn(`History of all IDs is incomplete: ${(0, errors_1.formatError)(firstError)}`);
                                }
                                rows.sort(sortByTs);
                                try {
                                    // without rows, the error is the answer: an empty list means "no data"
                                    (0, aggregate_1.sendResponse)(this, msg, '', options, firstError && !rows.length ? (0, errors_1.formatError)(firstError) : rows, startTime);
                                }
                                catch (e) {
                                    (0, aggregate_1.sendResponse)(this, msg, '', options, e.toString(), startTime);
                                }
                            }
                        });
                    }
                }
            });
        }
    }
    update(id, state, cb) {
        // first try to find the value in not yet saved data
        let found = false;
        if (this.sqlDPs[id]) {
            const res = this.sqlDPs[id].list;
            if (res) {
                for (let i = res.length - 1; i >= 0; i--) {
                    if (res[i].state.ts === state.ts) {
                        if (state.val !== undefined) {
                            const val = (0, messages_1.valueForTable)(res[i].table, state.val);
                            if (val instanceof Error) {
                                cb?.(new Error(`Cannot update ${id}: ${val.message}`));
                                return;
                            }
                            res[i].state.val = val;
                        }
                        if (state.q !== undefined && res[i].state.q !== undefined) {
                            res[i].state.q = state.q;
                        }
                        if (state.from !== undefined && res[i].from !== undefined) {
                            res[i].state.from = state.from;
                            // `from` is stored by its number (see `pushValueIntoDB`), not by the name
                            if (this.from[state.from] !== undefined) {
                                res[i].from = this.from[state.from];
                            }
                        }
                        if (state.ack !== undefined) {
                            res[i].state.ack = state.ack;
                        }
                        found = true;
                        break;
                    }
                }
            }
        }
        if (found) {
            cb?.();
            return;
        }
        if (!this.sqlDPs[id]) {
            // Logging is not (or no longer) enabled for this ID, so neither the type nor the index are known
            // in RAM. Read both from the `datapoints` table, so stored values can still be changed.
            this.#readIdIndexAndType(id, (err, index, type) => {
                if (err || index === undefined || type === undefined) {
                    cb?.(err || new Error(`Unknown ID: ${id}`));
                    return;
                }
                // the source is only known if it was used before, otherwise `_from` stays unchanged
                if (state.from && this.from[state.from] === undefined) {
                    return this.getFrom(state.from, err => {
                        if (err) {
                            this.log.warn(`Cannot get "from" for "${state.from}": ${err}`);
                        }
                        this.#updateInDb(id, dbNames[type], index, state, cb);
                    });
                }
                this.#updateInDb(id, dbNames[type], index, state, cb);
            });
            return;
        }
        this.prepareTaskCheckTypeAndDbId(id, state, false, (err) => {
            if (err) {
                return cb?.(err);
            }
            this.#updateInDb(id, dbNames[this.sqlDPs[id].type], this.sqlDPs[id].index, state, cb);
        });
    }
    /** Build and execute the UPDATE query for one entry of one datapoint */
    #updateInDb(id, table, index, state, cb) {
        // the dialects write numbers and booleans into the statement as they are: check the value first
        const val = state.val === undefined ? undefined : (0, messages_1.valueForTable)(table, state.val);
        if (val instanceof Error) {
            cb?.(new Error(`Cannot update ${id}: ${val.message}`));
            return;
        }
        const query = this.sqlFuncs.update(this.config.dbname, index, { ts: state.ts, val, q: state.q, ack: state.ack }, state.from !== undefined ? this.from[state.from] : undefined, table);
        this.#executeQueries(id, [query], cb);
    }
    #delete(id, state, cb) {
        // first try to find the value in not yet saved data
        let found = false;
        if (this.sqlDPs[id]) {
            const res = this.sqlDPs[id].list;
            if (res) {
                if (state.mode === 'all') {
                    this.sqlDPs[id].list = [];
                }
                else {
                    for (let i = res.length - 1; i >= 0; i--) {
                        if (state.mode === 'range') {
                            if (res[i].state.ts >= state.start && res[i].state.ts <= state.end) {
                                res.splice(i, 1);
                            }
                        }
                        else if (res[i].state.ts === state.ts) {
                            res.splice(i, 1);
                            found = true;
                            break;
                        }
                    }
                }
            }
        }
        if (found) {
            cb?.();
            return;
        }
        if (!this.sqlDPs[id]) {
            // Logging is not (or no longer) enabled for this ID, so neither the type nor the index are known
            // in RAM. Read both from the `datapoints` table, so the already stored values can still be deleted.
            this.#readIdIndexAndType(id, (err, index, type) => {
                if (err || index === undefined || type === undefined) {
                    cb?.(err || new Error(`Unknown ID: ${id}`));
                    return;
                }
                this.#deleteFromDb(id, dbNames[type], index, state, cb);
            });
            return;
        }
        this.prepareTaskCheckTypeAndDbId(id, state, false, err => {
            if (err) {
                return cb?.(err);
            }
            this.#deleteFromDb(id, dbNames[this.sqlDPs[id].type], this.sqlDPs[id].index, state, cb);
        });
    }
    /**
     * Read the index and the stored data type of one datapoint from the `datapoints` table.
     *
     * In contrast to `getId`, this never creates or modifies anything and it works for IDs that are not
     * (or no longer) enabled for logging, i.e., that are not in `sqlDPs`.
     */
    #readIdIndexAndType(id, cb) {
        if (!(0, messages_1.isId)(id)) {
            // without a name `getIdSelect` returns every datapoint, and the first row would be taken
            setImmediate(() => cb(new Error('No ID given')));
            return;
        }
        if (!this.clientPool) {
            this.log.warn(`No connection to the database, cannot look up "${id}"`);
            setImmediate(() => cb(new Error('No Connection to database')));
            return;
        }
        const query = this.sqlFuncs.getIdSelect(this.config.dbname, id);
        this.#debugStatement(query);
        this.borrowClientFromPool((err, client) => {
            if (err || !client) {
                this.returnClientToPool(client);
                cb(err || new Error('No client'));
                return;
            }
            client.execute(query, (err, rows) => {
                this.returnClientToPool(client);
                if (err) {
                    this.log.error(`Cannot select ${(0, statement_1.statementToString)(query)}: ${err}`);
                    cb(err);
                }
                else if (!rows?.length) {
                    cb(new Error(`Unknown ID: ${id}`));
                }
                else if (typeof rows[0].type !== 'number' || !dbNames[rows[0].type]) {
                    cb(new Error(`No valid data type stored for ${id}: ${rows[0].type}`));
                }
                else {
                    cb(null, rows[0].id, rows[0].type);
                }
            });
        });
    }
    /** Build and execute the DELETE query for one datapoint */
    #deleteFromDb(id, table, index, state, cb) {
        const queries = [this.#buildDeleteQuery(table, index, state)];
        // the counter values of a numeric datapoint are stored in an own table (like in `checkRetention`)
        if (table === 'ts_number') {
            queries.push(this.#buildDeleteQuery('ts_counter', index, state));
        }
        this.#executeQueries(id, queries, cb);
    }
    /** Build the DELETE query for one table of one datapoint */
    #buildDeleteQuery(table, index, state) {
        // The mode is explicit: with `if (state.start && state.end)` an unparsable start (NaN) or a
        // start of 0 fell through to "delete every entry of the datapoint".
        if (state.mode === 'range') {
            return this.sqlFuncs.deleteFromTable(this.config.dbname, table, index, state.start, state.end);
        }
        if (state.mode === 'one') {
            return this.sqlFuncs.deleteFromTable(this.config.dbname, table, index, state.ts);
        }
        return this.sqlFuncs.deleteFromTable(this.config.dbname, table, index);
    }
    /** Execute the given queries one after another and stop at the first error */
    #executeQueries(id, queries, cb) {
        const query = queries.shift();
        if (!query) {
            cb?.();
            return;
        }
        const next = (err) => {
            if (err || !queries.length) {
                cb?.(err);
                return;
            }
            this.#executeQueries(id, queries, cb);
        };
        if (!this.multiRequests) {
            if (this.#queueFull()) {
                const error = `Cannot queue new requests, because more than ${MAX_TASKS}`;
                this.log.error(error);
                cb?.(new Error(error));
            }
            else {
                this.tasks.push({ operation: 'query', query, id, callback: next });
                this.tasks.length === 1 && this.processTasks();
            }
        }
        else {
            this._executeQuery(query, id, next);
        }
    }
    /**
     * Execute the requests of one `update`/`delete`/`deleteAll` message and answer it once, after the last
     * one has finished. Entries the parser refused and entries the database refused are both reported;
     * before, a list of entries was answered with `success: true` while the writes were still running.
     */
    #runRequests(msg, parsed, run) {
        const errors = [...parsed.errors];
        const answer = () => {
            if (!msg.callback) {
                return;
            }
            this.sendTo(msg.from, msg.command, errors.length
                ? {
                    error: errors.length === 1 ? errors[0] : `${errors.length} errors: ${errors.join('; ')}`,
                    errors,
                    sqlConnected: !!this.clientPool,
                }
                : { success: true, sqlConnected: !!this.clientPool }, msg.callback);
        };
        if (!parsed.requests.length) {
            if (errors.length) {
                this.log.warn(`${msg.command}: ${errors.join('; ')}`);
            }
            answer();
            return;
        }
        this.log.debug(`${msg.command} ${parsed.requests.length} items`);
        let pending = parsed.requests.length;
        for (const request of parsed.requests) {
            run(request, err => {
                if (err) {
                    errors.push(err.message);
                }
                if (!--pending) {
                    if (errors.length) {
                        this.log.warn(`${msg.command}: ${errors.join('; ')}`);
                    }
                    answer();
                }
            });
        }
    }
    updateState(msg) {
        this.#runRequests(msg, (0, messages_1.parseUpdateRequests)(msg.message, id => this.aliasMap[id] || id), (request, cb) => this.update(request.id, request.state, cb));
    }
    deleteHistoryEntry(msg) {
        this.#runRequests(msg, (0, messages_1.parseDeleteRequests)(msg.message, false, Date.now(), id => this.aliasMap[id] || id), (request, cb) => this.#delete(request.id, this.#deleteRange(request), cb));
    }
    deleteStateAll(msg) {
        this.#runRequests(msg, (0, messages_1.parseDeleteRequests)(msg.message, true, Date.now(), id => this.aliasMap[id] || id), (request, cb) => this.#delete(request.id, { mode: 'all' }, cb));
    }
    #deleteRange(request) {
        if ('ts' in request) {
            return { mode: 'one', ts: request.ts };
        }
        if ('start' in request) {
            return { mode: 'range', start: request.start, end: request.end };
        }
        return { mode: 'all' };
    }
    storeStatePushData(id, state, applyRules) {
        if (!(0, messages_1.isId)(id)) {
            throw new Error(`ID ${JSON.stringify(id)} is not valid`);
        }
        if (!state || typeof state !== 'object') {
            throw new Error(`State ${JSON.stringify(state)} for ${id} is not valid`);
        }
        // `ts` and `q` are written into the statement as numbers: refuse anything else here, the
        // conversion in `prepareTaskReadDbId` only runs once the index of the datapoint is known
        const ts = state.ts === undefined || state.ts === null ? Date.now() : (0, messages_1.toTimestamp)(state.ts);
        if (ts === undefined) {
            throw new Error(`Timestamp ${JSON.stringify(state.ts)} for ${id} is not valid`);
        }
        const q = (0, messages_1.toQuality)(state.q);
        if (q === undefined) {
            throw new Error(`Quality ${JSON.stringify(state.q)} for ${id} is not valid`);
        }
        state = { ...state, ts, q, ack: !!state.ack, from: typeof state.from === 'string' ? state.from : '' };
        if (!this.sqlDPs[id]?.config) {
            if (applyRules) {
                throw new Error(`sql not enabled for ${id}, so can not apply the rules as requested`);
            }
            this.sqlDPs[id] ||= {};
            this.sqlDPs[id].realId = id;
        }
        return new Promise((resolve, reject) => {
            const push = () => {
                if (applyRules) {
                    this.pushHistory(id, state);
                    resolve(true);
                }
                else {
                    this.pushHelper(id, state, err => {
                        if (err) {
                            reject(new Error(`Error writing state for ${id}: ${err.message}, Data: ${JSON.stringify(state)}`));
                        }
                        else {
                            resolve(true);
                        }
                    });
                }
            };
            // Without a configuration, the type would be guessed from the value and could then even overwrite
            // the type in the `datapoints` table. Use the stored type of an already known datapoint instead.
            if (!this.sqlDPs[id].config && this.sqlDPs[id].type === undefined) {
                this.#readIdIndexAndType(id, (err, index, type) => {
                    if (!err && index !== undefined && type !== undefined) {
                        this.sqlDPs[id].index = index;
                        this.sqlDPs[id].type = type;
                        this.sqlDPs[id].dbType = type;
                    }
                    push();
                });
                return;
            }
            push();
        });
    }
    async storeState(msg) {
        if (!msg.message) {
            this.log.error('storeState called with invalid data');
            return this.sendTo(msg.from, msg.command, {
                error: `Invalid call: ${JSON.stringify(msg)}`,
            }, msg.callback);
        }
        const errors = [];
        let successCount = 0;
        if (Array.isArray(msg.message)) {
            this.log.debug(`storeState ${msg.message.length} items`);
            for (let i = 0; i < msg.message.length; i++) {
                // an empty entry (`null`) is reported like any other invalid one, and the rest is stored
                const item = msg.message[i] || {};
                const id = this.aliasMap[item.id] ? this.aliasMap[item.id] : item.id;
                try {
                    await this.storeStatePushData(id, item.state, item.rules);
                    successCount++;
                }
                catch (err) {
                    errors.push(err.message);
                }
            }
        }
        else if (msg.message.id && Array.isArray(msg.message.state)) {
            this.log.debug(`storeState ${msg.message.state.length} items`);
            const id = this.aliasMap[msg.message.id] ? this.aliasMap[msg.message.id] : msg.message.id;
            for (let j = 0; j < msg.message.state.length; j++) {
                try {
                    await this.storeStatePushData(id, msg.message.state[j], msg.message.rules);
                    successCount++;
                }
                catch (err) {
                    errors.push(err.message);
                }
            }
        }
        else if (msg.message.id && msg.message.state) {
            this.log.debug('storeState 1 item');
            const id = this.aliasMap[msg.message.id] ? this.aliasMap[msg.message.id] : msg.message.id;
            try {
                await this.storeStatePushData(id, msg.message.state, msg.message.rules);
                successCount++;
            }
            catch (err) {
                errors.push(err.message);
            }
        }
        else {
            this.log.error('storeState called with invalid data');
            return this.sendTo(msg.from, msg.command, {
                error: `Invalid call: ${JSON.stringify(msg)}`,
            }, msg.callback);
        }
        if (errors.length) {
            this.log.warn(`storeState executed with ${errors.length} errors: ${errors.join(', ')}`);
            return this.sendTo(msg.from, msg.command, {
                error: `${errors.length} errors happened while storing data`,
                errors: errors,
                successCount,
            }, msg.callback);
        }
        this.log.debug(`storeState executed with ${successCount} states successfully`);
        this.sendTo(msg.from, msg.command, {
            success: true,
            successCount,
            sqlConnected: !!this.clientPool,
        }, msg.callback);
    }
    /**
     * Read the stored values of one datapoint page by page.
     *
     * In contrast to `getHistory`, the rows are returned exactly as they are in the database: no aggregation,
     * no interpolation, no border values and no rounding - only `ts` is always a number. Together with the total
     * number of matching entries (unless `noTotal` is set), so that a table can page through them. Works for
     * datapoints that are not (or no longer) enabled for logging too.
     */
    getRawEntries(msg) {
        if (!(0, messages_1.isId)(msg.message?.id)) {
            this.log.error('getRawEntries called with invalid data');
            return this.sendTo(msg.from, msg.command, { error: `Invalid call: ${JSON.stringify(msg)}` }, msg.callback);
        }
        const toTs = (value) => {
            if (value === undefined || value === null || value === '') {
                return undefined;
            }
            const ts = typeof value === 'number' ? value : new Date(value).getTime();
            return isFinite(ts) ? ts : undefined;
        };
        const id = this.aliasMap[msg.message.id] || msg.message.id;
        const options = {
            start: toTs(msg.message.start),
            end: toTs(msg.message.end),
            limit: Math.min(Math.max(parseInt(msg.message.limit, 10) || 100, 1), MAX_RAW_ENTRIES),
            offset: Math.max(parseInt(msg.message.offset, 10) || 0, 0),
            sort: msg.message.sort === 'asc' ? 'asc' : 'desc',
            noTotal: msg.message.noTotal === true,
        };
        this.#readIdIndexAndType(id, (err, index, type) => {
            if (err || index === undefined || type === undefined) {
                return this.sendTo(msg.from, msg.command, { error: (err || new Error(`Unknown ID: ${id}`)).message }, msg.callback);
            }
            const table = dbNames[type];
            this.borrowClientFromPool((err, client) => {
                if (err || !client) {
                    this.returnClientToPool(client);
                    return this.sendTo(msg.from, msg.command, { error: (err || new Error('No client')).message }, msg.callback);
                }
                const readEntries = (total) => {
                    const query = this.sqlFuncs.getRawEntries(this.config.dbname, table, index, options);
                    this.#debugStatement(query);
                    client.execute(query, (err, rows) => {
                        this.returnClientToPool(client);
                        if (err) {
                            this.log.error(`Cannot select ${(0, statement_1.statementToString)(query)}: ${err}`);
                            return this.sendTo(msg.from, msg.command, { error: err.message }, msg.callback);
                        }
                        // PostgreSQL and MS SQL return a bigint column as string
                        const result = rows || [];
                        for (const row of result) {
                            if (typeof row.ts === 'string') {
                                row.ts = parseInt(row.ts, 10);
                            }
                        }
                        this.sendTo(msg.from, msg.command, {
                            id: msg.message.id,
                            index,
                            type: storageTypes[type],
                            table,
                            total,
                            limit: options.limit,
                            offset: options.offset,
                            sort: options.sort,
                            result,
                        }, msg.callback);
                    });
                };
                if (options.noTotal) {
                    // the count is a scan of the whole range - the export of the data browser reads it in
                    // windows and counts only once, with its first request
                    return readEntries(undefined);
                }
                const countQuery = this.sqlFuncs.getRawEntriesCount(this.config.dbname, table, index, options);
                this.#debugStatement(countQuery);
                client.execute(countQuery, (err, rows) => {
                    if (err) {
                        this.returnClientToPool(client);
                        this.log.error(`Cannot select ${(0, statement_1.statementToString)(countQuery)}: ${err}`);
                        return this.sendTo(msg.from, msg.command, { error: err.message }, msg.callback);
                    }
                    // PostgreSQL returns the count of a bigint column as string
                    readEntries(rows?.[0] ? parseInt(rows[0].total, 10) || 0 : 0);
                });
            });
        });
    }
    /**
     * Names under which this instance stores values according to the custom settings: the alias
     * name if one is configured, otherwise the ID - with logging enabled or not.
     *
     * One view read instead of one object read per datapoint. Errors are thrown, not swallowed (see
     * `#collectStatistics`).
     */
    async #configuredNames() {
        const names = new Set();
        const doc = await this.getObjectViewAsync('system', 'custom', {});
        for (const row of doc?.rows || []) {
            const custom = row.value?.[this.namespace];
            if (custom) {
                names.add(custom.aliasId || row.id);
            }
        }
        return names;
    }
    /**
     * Collect per-datapoint statistics for the whole database.
     *
     * Costs one `GROUP BY id` plus one size query per time series table, not one query per
     * datapoint: a database that has collected data for years holds thousands of IDs.
     */
    async #collectStatistics() {
        const client = await new Promise((resolve, reject) => this.borrowClientFromPool((err, c) => {
            if (err || !c) {
                this.returnClientToPool(c);
                reject(err || new Error('No client'));
            }
            else {
                resolve(c);
            }
        }));
        const execute = (query) => new Promise((resolve, reject) => client.execute(query, (e, rows) => (e ? reject(e) : resolve(rows || []))));
        try {
            const datapoints = await execute(this.sqlFuncs.getIdSelect(this.config.dbname));
            const counts = {};
            const tableOfIndex = {};
            const avgRowLength = {};
            for (const table of STAT_TABLES) {
                const rows = await execute(this.sqlFuncs.getIdCounts(this.config.dbname, table));
                for (const row of rows) {
                    // ts_counter mirrors values that also live in ts_number, so it must not
                    // overwrite the count of the table that actually holds the series
                    if (table === 'ts_counter' && counts[row.id]) {
                        continue;
                    }
                    counts[row.id] = {
                        cnt: Number(row.cnt),
                        firstTs: Number(row.first_ts),
                        lastTs: Number(row.last_ts),
                    };
                    tableOfIndex[row.id] = table;
                }
                try {
                    const [size] = await execute(this.sqlFuncs.getTableSize(this.config.dbname, table));
                    avgRowLength[table] = size ? Number(size.avg_row_length) : null;
                }
                catch (e) {
                    // SQLite's dbstat is not compiled into every build and a restricted role may
                    // not reach the catalog. Report "size unknown" rather than failing the request.
                    this.log.debug(`Cannot determine the size of ${table}: ${e?.message || e}`);
                    avgRowLength[table] = null;
                }
            }
            // Names that still have custom settings of this instance, also with logging switched off.
            // With an alias the values are stored under the alias name, which has no object.
            const sources = {
                isLogged: name => !!this.sqlDPs[name],
                configured: await this.#configuredNames(),
                // errors are not caught on purpose, see resolveStatus()
                objectExists: async (name) => !!(await this.getForeignObjectAsync(name)),
            };
            const stats = [];
            for (const dp of datapoints) {
                const measured = counts[dp.id];
                const table = tableOfIndex[dp.id] || null;
                const status = await (0, statistics_1.resolveStatus)(dp.name, sources);
                stats.push({
                    id: dp.name,
                    index: dp.id,
                    type: typeof dp.type === 'number' ? storageTypes[dp.type] : null,
                    table,
                    count: measured?.cnt || 0,
                    firstTs: measured?.firstTs ?? null,
                    lastTs: measured?.lastTs ?? null,
                    estimatedBytes: (0, statistics_1.estimateBytes)(measured?.cnt || 0, table ? avgRowLength[table] : null),
                    status,
                });
            }
            stats.sort((a, b) => (a.id > b.id ? 1 : a.id < b.id ? -1 : 0));
            return stats;
        }
        finally {
            this.returnClientToPool(client);
        }
    }
    /**
     * Delete every stored value of the given datapoints, and their `datapoints` rows.
     *
     * @param victims the datapoints to remove
     */
    async #deleteDatapoints(victims) {
        const client = await new Promise((resolve, reject) => this.borrowClientFromPool((err, c) => {
            if (err || !c) {
                this.returnClientToPool(c);
                reject(err || new Error('No client'));
            }
            else {
                resolve(c);
            }
        }));
        const execute = (query) => new Promise((resolve, reject) => client.execute(query, e => (e ? reject(e) : resolve())));
        try {
            let rows = 0;
            for (const victim of victims) {
                // Delete from every table, not only the one the type suggests: a datapoint whose
                // storage type was switched over the years has rows in more than one of them.
                for (const table of STAT_TABLES) {
                    await execute(this.sqlFuncs.deleteFromTable(this.config.dbname, table, victim.index));
                }
                await execute(this.sqlFuncs.deleteDatapoint(this.config.dbname, victim.index));
                // No in-memory index to drop: only datapoints that are not logged are removed, and
                // the index cache lives in `sqlDPs`. (`this.from` maps source names, not datapoints.)
                rows += victim.count;
            }
            return { datapoints: victims.length, rows };
        }
        finally {
            this.returnClientToPool(client);
        }
    }
    /**
     * Answer `getDpStatistics` with one row per datapoint plus totals.
     *
     * @param msg the message to answer
     */
    getDpStatistics(msg) {
        void this.#collectStatistics()
            .then(stats => this.sendTo(msg.from, msg.command, { success: true, result: stats, summary: (0, statistics_1.summarize)(stats) }, msg.callback))
            .catch(e => {
            this.log.error(`Cannot collect statistics: ${(0, errors_1.formatError)(e)}`);
            this.sendTo(msg.from, msg.command, { error: e?.message || String(e) }, msg.callback);
        });
    }
    /**
     * Answer `cleanupOrphaned`: remove the values of datapoints nobody logs any more.
     *
     * Without `confirm: true` nothing is deleted and the answer only reports what a confirmed run
     * would remove, so the GUI can show the list and the counts before anything is lost. The same
     * collection feeds both, so the preview and the deletion cannot disagree about what is
     * orphaned.
     *
     * @param msg the message to answer
     */
    cleanupOrphaned(msg) {
        const scope = msg.message?.scope || {};
        const confirmed = msg.message?.confirm === true;
        void this.#collectStatistics()
            .then(async (stats) => {
            const victims = (0, statistics_1.selectForCleanup)(stats, scope);
            const preview = {
                datapoints: victims.length,
                rows: victims.reduce((sum, v) => sum + v.count, 0),
                estimatedBytes: victims.some(v => v.estimatedBytes === null)
                    ? null
                    : victims.reduce((sum, v) => sum + (v.estimatedBytes || 0), 0),
                items: victims,
            };
            if (!confirmed) {
                this.sendTo(msg.from, msg.command, { success: true, dryRun: true, ...preview }, msg.callback);
                return;
            }
            const deleted = await this.#deleteDatapoints(victims);
            if (this.#isOwnDatabase && victims.length) {
                const names = victims.map(({ id }) => id);
                (0, redundancy_1.getPair)(this)?.changeRecords?.({ command: 'deleteDatapoints', message: names });
            }
            this.log.info(`Cleanup removed ${deleted.rows} values of ${deleted.datapoints} datapoint(s) that are not logged any more`);
            this.sendTo(msg.from, msg.command, { success: true, dryRun: false, ...preview, deleted }, msg.callback);
        })
            .catch(e => {
            this.log.error(`Cleanup failed: ${(0, errors_1.formatError)(e)}`);
            this.sendTo(msg.from, msg.command, { error: e?.message || String(e) }, msg.callback);
        });
    }
    /**
     * Return all datapoints that have an entry in the `datapoints` table - no matter whether their logging is
     * still enabled or not.
     *
     * In contrast to `getDpOverview`, this is only one SELECT and answers immediately: `getDpOverview`
     * additionally determines the first timestamp of every datapoint and pauses 5 seconds between the types.
     *
     * @param msg the message to answer
     */
    getDatapoints(msg) {
        const query = this.sqlFuncs.getIdSelect(this.config.dbname);
        this.#debugStatement(query);
        this.borrowClientFromPool((err, client) => {
            if (err || !client) {
                this.returnClientToPool(client);
                return this.sendTo(msg.from, msg.command, { error: (err || new Error('No client')).message }, msg.callback);
            }
            client.execute(query, (err, rows) => {
                this.returnClientToPool(client);
                if (err) {
                    this.log.error(`Cannot select ${(0, statement_1.statementToString)(query)}: ${err}`);
                    return this.sendTo(msg.from, msg.command, { error: err.message }, msg.callback);
                }
                const result = (rows || [])
                    .map(row => ({
                    id: row.name,
                    index: row.id,
                    type: typeof row.type === 'number' ? storageTypes[row.type] : null,
                }))
                    .sort((a, b) => (a.id > b.id ? 1 : a.id < b.id ? -1 : 0));
                this.sendTo(msg.from, msg.command, { success: true, result }, msg.callback);
            });
        });
    }
    getDpOverview(msg) {
        const result = [];
        const query = this.sqlFuncs.getIdSelect(this.config.dbname);
        this.#debugStatement(query);
        this.borrowClientFromPool((err, client) => {
            if (err || !client) {
                this.returnClientToPool(client);
                return this.sendTo(msg.from, msg.command, {
                    error: `Cannot select ${(0, statement_1.statementToString)(query)}: ${err || 'no client'}`,
                }, msg.callback);
            }
            client.execute(query, (err, rows /* , fields */) => {
                if (err) {
                    this.returnClientToPool(client);
                    this.log.error(`Cannot select ${(0, statement_1.statementToString)(query)}: ${err}`);
                    this.sendTo(msg.from, msg.command, {
                        error: `Cannot select ${(0, statement_1.statementToString)(query)}: ${err}`,
                    }, msg.callback);
                    return;
                }
                if (this.#isDebug()) {
                    this.log.debug(`Query result ${JSON.stringify(rows)}`);
                }
                if (rows?.length) {
                    for (let r = 0; r < rows.length; r++) {
                        result[rows[r].type] ||= {};
                        result[rows[r].type][rows[r].id] = { name: rows[r].name };
                        switch (dbNames[rows[r].type]) {
                            case 'ts_number':
                                result[rows[r].type][rows[r].id].type = 'number';
                                break;
                            case 'ts_string':
                                result[rows[r].type][rows[r].id].type = 'string';
                                break;
                            case 'ts_bool':
                                result[rows[r].type][rows[r].id].type = 'boolean';
                                break;
                        }
                    }
                    if (this.#isDebug()) {
                        this.log.debug(`initialisation result: ${JSON.stringify(result)}`);
                    }
                }
                // Also with an empty table: this returns the connection and sends the answer.
                this.getFirstTsForIds(client, 0, result, msg);
            });
        });
    }
    getFirstTsForIds(client, typeId, resultData, msg) {
        if (typeId < dbNames.length) {
            if (!resultData[typeId]) {
                this.getFirstTsForIds(client, (typeId + 1), resultData, msg);
            }
            else {
                const query = this.sqlFuncs.getFirstTs(this.config.dbname, dbNames[typeId]);
                this.#debugStatement(query);
                client.execute(query, (err, rows /* , fields */) => {
                    if (err) {
                        this.returnClientToPool(client);
                        this.log.error(`Cannot select ${(0, statement_1.statementToString)(query)}: ${err}`);
                        this.sendTo(msg.from, msg.command, {
                            error: `Cannot select ${(0, statement_1.statementToString)(query)}: ${err}`,
                        }, msg.callback);
                        return;
                    }
                    if (this.#isDebug()) {
                        this.log.debug(`Query result ${JSON.stringify(rows)}`);
                    }
                    if (rows?.length) {
                        for (let r = 0; r < rows.length; r++) {
                            if (resultData[typeId][rows[r].id]) {
                                resultData[typeId][rows[r].id].ts = rows[r].ts;
                            }
                        }
                    }
                    if (this.#isDebug()) {
                        this.log.debug(`enhanced result (${typeId}): ${JSON.stringify(resultData)}`);
                    }
                    this.dpOverviewTimeout = setTimeout((_client, typeId, resultData, msg) => {
                        this.dpOverviewTimeout = null;
                        this.getFirstTsForIds(_client, typeId, resultData, msg);
                    }, 5000, client, typeId + 1, resultData, msg);
                });
            }
        }
        else {
            this.returnClientToPool(client);
            this.log.debug('consolidate data ...');
            const result = {};
            for (let ti = 0; ti < dbNames.length; ti++) {
                if (resultData[ti]) {
                    for (const index in resultData[ti]) {
                        if (!Object.prototype.hasOwnProperty.call(resultData[ti], index)) {
                            continue;
                        }
                        const id = resultData[ti][index].name;
                        if (!result[id]) {
                            result[id] = {
                                type: resultData[ti][index].type || 'undefined',
                                ts: resultData[ti][index].ts,
                            };
                        }
                        else {
                            result[id].type = 'undefined';
                            if (result[id].ts !== undefined &&
                                (resultData[ti][index].ts === undefined || resultData[ti][index].ts < result[id].ts)) {
                                result[id].ts = resultData[ti][index].ts;
                            }
                        }
                    }
                }
            }
            if (this.#isDebug()) {
                this.log.debug(`Result: ${JSON.stringify(result)}`);
            }
            this.sendTo(msg.from, msg.command, {
                success: true,
                result: result,
            }, msg.callback);
        }
    }
    enableHistory(msg) {
        if (!msg.message?.id) {
            this.log.error('enableHistory called with invalid data');
            this.sendTo(msg.from, msg.command, { error: 'Invalid call' }, msg.callback);
            return;
        }
        const obj = {};
        obj.common = {};
        obj.common.custom = {};
        obj.common.custom[this.namespace] = msg.message.options || {};
        obj.common.custom[this.namespace].enabled = true;
        this.extendForeignObject(msg.message.id, obj, err => {
            if (err) {
                this.log.error(`enableHistory: ${(0, errors_1.formatError)(err)}`);
                this.sendTo(msg.from, msg.command, {
                    // an Error object arrives as {}
                    error: (0, errors_1.formatError)(err),
                }, msg.callback);
            }
            else {
                this.log.info(JSON.stringify(obj));
                this.sendTo(msg.from, msg.command, { success: true }, msg.callback);
            }
        });
    }
    disableHistory(msg) {
        if (!msg.message?.id) {
            this.log.error('disableHistory called with invalid data');
            return this.sendTo(msg.from, msg.command, {
                error: 'Invalid call',
            }, msg.callback);
        }
        const obj = {};
        obj.common = {};
        obj.common.custom = {
            [this.namespace]: {
                enabled: false,
            },
        };
        this.extendForeignObject(msg.message.id, obj, err => {
            if (err) {
                this.log.error(`disableHistory: ${(0, errors_1.formatError)(err)}`);
                this.sendTo(msg.from, msg.command, {
                    // an Error object arrives as {}
                    error: (0, errors_1.formatError)(err),
                }, msg.callback);
            }
            else {
                this.log.info(JSON.stringify(obj));
                this.sendTo(msg.from, msg.command, { success: true }, msg.callback);
            }
        });
    }
    getEnabledDPs(msg) {
        const data = {};
        for (const id in this.sqlDPs) {
            if (Object.prototype.hasOwnProperty.call(this.sqlDPs, id) && this.sqlDPs[id]?.config?.enabled) {
                data[this.sqlDPs[id].realId] = this.sqlDPs[id].config;
            }
        }
        this.sendTo(msg.from, msg.command, data, msg.callback);
    }
    /**
     * Align the connection settings with the MySQL container declared in docker-compose.yaml.
     *
     * The container itself (image, ports, volumes, credentials) is defined there and created by the
     * docker plugin. This only mirrors the values the adapter needs to connect, because the admin UI
     * hides host/port/user/password/dbname/dbtype while the docker container is enabled and those
     * fields may still hold stale values from a previous manual setup.
     */
    applyDockerMysqlConfig(config) {
        config.dockerMysql ||= { enabled: false };
        config.dbtype = 'mysql';
        config.dbname = 'iobroker';
        config.user = 'iobroker';
        config.password = 'iobroker';
        config.dockerMysql.port = parseInt(config.dockerMysql.port || '3306', 10) || 3306;
        config.port = config.dockerMysql.port;
        config.host = config.dockerMysql.bind || '127.0.0.1';
        // The container is reached over TCP on the published port; a socket path left over from a
        // previous manual setup would otherwise win over it in buildMySQLOptions().
        config.socketPath = '';
        config.multiRequests = true;
        config.maxConnections = 100;
        if (config.dockerPhpMyAdmin) {
            config.dockerPhpMyAdmin.port = parseInt(config.dockerPhpMyAdmin.port || '8080', 10) || 8080;
        }
    }
    normalizeAdapterConfig(config) {
        config.dbname ||= 'iobroker';
        if (config.writeNulls === undefined) {
            config.writeNulls = true;
        }
        // ms; 0 writes every value at once, as before. At most a minute of values waits in RAM, and the timer
        // runs at most 10 times a second: every run walks through all datapoints.
        const writeWindow = parseInt(config.pgWriteWindow, 10) || 0;
        config.pgWriteWindow = writeWindow > 0 ? Math.min(60_000, Math.max(100, writeWindow)) : 0;
        config.pgSynchronousCommitOff = !!config.pgSynchronousCommitOff;
        config.pgAggregateInDatabase = !!config.pgAggregateInDatabase;
        config.retention = parseInt(config.retention, 10) || 0;
        if (config.retention === -1) {
            // Custom timeframe
            config.retention = (parseInt(config.customRetentionDuration, 10) || 0) * 24 * 60 * 60;
        }
        config.debounce = parseInt(config.debounce, 10) || 0;
        config.requestInterval =
            config.requestInterval === undefined || config.requestInterval === null || config.requestInterval === ''
                ? 0
                : parseInt(config.requestInterval, 10) || 0;
        config.changesRelogInterval = (0, values_1.parseRelogInterval)(config.changesRelogInterval);
        if (!clients[config.dbtype]) {
            this.log.error(`Unknown DB type: ${config.dbtype}`);
            void this.stop?.();
        }
        if (config.multiRequests !== undefined && config.dbtype !== 'sqlite') {
            clients[config.dbtype].multiRequests = config.multiRequests;
        }
        if (config.maxConnections !== undefined && config.dbtype !== 'sqlite') {
            config.maxConnections = parseInt(config.maxConnections, 10);
            if (!config.maxConnections || config.maxConnections < 1) {
                // 0 is not "unlimited": every borrow would wait for a free connection that never comes
                this.log.warn(`Invalid value for maximum concurrent connections "${this.config.maxConnections}", using 100`);
                config.maxConnections = 100;
            }
        }
        else {
            config.maxConnections = 1; // SQLite does not support multiple connections
        }
        if (config.changesMinDelta !== null && config.changesMinDelta !== undefined) {
            config.changesMinDelta = parseFloat(config.changesMinDelta.toString().replace(/,/g, '.'));
        }
        else {
            config.changesMinDelta = 0;
        }
        if (config.blockTime !== null && config.blockTime !== undefined) {
            config.blockTime = parseInt(config.blockTime, 10) || 0;
        }
        else {
            if (config.debounce !== null && config.debounce !== undefined) {
                config.debounce = parseInt(config.debounce, 10) || 0;
            }
            else {
                config.blockTime = 0;
            }
        }
        if (config.debounceTime !== null && config.debounceTime !== undefined) {
            config.debounceTime = parseInt(config.debounceTime, 10) || 0;
        }
        else {
            config.debounceTime = 0;
        }
        if (config.maxLength !== null && config.maxLength !== undefined) {
            config.maxLength = parseInt(config.maxLength, 10) || 0;
        }
        else {
            config.maxLength = 0;
        }
        this.multiRequests = clients[config.dbtype].multiRequests;
        if (!this.multiRequests) {
            config.writeNulls = false;
        }
        config.port = parseInt(config.port, 10) || 0;
        // Only MySQL can use a unix socket. The field stays visible for other dialects in older
        // configurations, so clear it rather than letting it silently change how they connect.
        config.socketPath = typeof config.socketPath === 'string' ? config.socketPath.trim() : '';
        if (config.socketPath && config.dbtype !== 'mysql') {
            this.log.warn(`A unix socket is only supported for MySQL, ignoring it for "${config.dbtype}"`);
            config.socketPath = '';
        }
        if (config.round !== null && config.round !== undefined && config.round !== '') {
            config.round = parseInt(config.round, 10);
            if (!isFinite(config.round) || config.round < 0) {
                config.round = null;
                this.log.info(`Invalid round value: ${config.round} - ignore, do not round values`);
            }
            else {
                config.round = Math.pow(10, config.round);
            }
        }
        else {
            config.round = null;
        }
        return config;
    }
    /**
     * Make sure the 'iobroker' user exists in the containerized MySQL.
     *
     * The mysql image already creates it from MYSQL_USER/MYSQL_PASSWORD on first start, so this is a
     * fallback for volumes that were created before those variables were declared. The container is
     * started by the docker plugin and may still be initialising, therefore the connection is retried.
     */
    async createUserInDocker(retries = 30) {
        const mySQLOptions = {
            host: this.config.host, // needed for PostgreSQL , MySQL
            user: 'root',
            password: this.config.dockerMysql.rootPassword || 'root_iobroker',
            port: this.config.port || undefined,
            ssl: this.config.encrypt
                ? {
                    rejectUnauthorized: !!this.config.rejectUnauthorized,
                }
                : undefined,
        };
        for (let attempt = 1; attempt <= retries; attempt++) {
            if (this.finished) {
                return;
            }
            const client = new mysql_client_1.MySQL2Client(mySQLOptions);
            try {
                await client.connectAsync();
                // Show all users
                const exists = await client.executeAsync(`SELECT EXISTS(SELECT 1 FROM mysql.user WHERE user = 'iobroker') as "ex";`);
                if (exists?.[0]?.ex !== 1) {
                    // create user
                    await client.executeAsync(`CREATE USER 'iobroker'@'%' IDENTIFIED BY 'iobroker';`);
                    await client.executeAsync(`GRANT ALL PRIVILEGES ON * . * TO 'iobroker'@'%';`);
                    await client.executeAsync(`FLUSH PRIVILEGES;`);
                }
                await client.disconnectAsync();
                return;
            }
            catch (e) {
                try {
                    await client.disconnectAsync();
                }
                catch {
                    // the connection was never established
                }
                if (attempt === retries) {
                    // Do not abort the start-up: the user is normally created by the image itself
                    this.log.warn(`Cannot verify the "iobroker" user in the MySQL container: ${e}`);
                    return;
                }
                this.log.debug(`MySQL container not ready yet (${attempt}/${retries}), waiting...`);
                await new Promise(resolve => setTimeout(resolve, 2000));
            }
        }
    }
    /**
     * Encrypt a database password that is still stored as plain text (once, after the update from
     * <= 4.4.1, see `isPlainPassword()`).
     *
     * js-controller has already run the plain text through its decryption, so `this.config.password`
     * is garbage at this point; the raw value from the instance object is the right one. It is used
     * for this start and written back encrypted with `updateConfig()`, which encrypts every
     * `encryptedNative` attribute. The change of the instance object restarts the instance once.
     *
     * Returns `true` when the encrypted value was written, i.e. a restart is on its way.
     *
     * Deliberately no "already migrated" flag in `native`: a default for it in
     * io-package.json could reach existing instances on an upgrade and skip the migration, which
     * would leave them with a wrong password. The prefix of the stored value says it reliably.
     */
    async migratePassword() {
        let raw;
        try {
            const obj = await this.getForeignObjectAsync(`system.adapter.${this.namespace}`);
            raw = obj?.native?.password;
        }
        catch (e) {
            this.log.error(`Cannot read object "system.adapter.${this.namespace}": ${e}`);
            return false;
        }
        if (!(0, password_1.isPlainPassword)(raw)) {
            return false;
        }
        this.config.password = raw;
        if ((0, redundancy_1.getPair)(this)?.role === 'slave') {
            // only the master of a redundant pair can store it
            return false;
        }
        try {
            await this.updateConfig({ password: raw });
            this.log.info('The database password is stored encrypted now, the instance restarts once');
            return true;
        }
        catch (e) {
            // the plain value still works for this start; the next start tries again
            this.log.warn(`Cannot store the database password encrypted: ${e}`);
            return false;
        }
    }
    /**
     * Take user and password from the stored credential `credentialId` (Settings → Credentials in the admin)
     * and restart when they are changed there, so that the adapter connects with the new login.
     *
     * If the credential cannot be read, the adapter does not connect: `user` and `password` of the
     * configuration are not the login the user chose. The credential is watched anyway, so creating or
     * fixing it starts the connection.
     *
     * @returns whether the login was read
     */
    async #applyStoredLogin() {
        const id = this.config.credentialId;
        let login = null;
        try {
            login = await (0, credentials_1.readDbLogin)(this, id);
            this.config.user = login.user;
            this.config.password = login.password;
            this.log.info(`Database login "${login.user}" from the credential "${id}"`);
        }
        catch (e) {
            this.log.error(`Cannot read the database login from the credential "${id}": ${(0, errors_1.formatError)(e)}`);
        }
        try {
            await (0, credentials_1.watchDbLogin)(this, id, login, () => {
                this.log.info(`The database login in the credential "${id}" was changed, the instance restarts`);
                this.restart();
            });
        }
        catch (e) {
            this.log.warn(`Cannot watch the credential "${id}" for changes: ${(0, errors_1.formatError)(e)}`);
        }
        return !!login;
    }
    /**
     * If every host of a redundant pair has a database of its own, the instance on the slave writes into it all the time.
     * Otherwise only the master uses the database. The slave loads the driver, and remembers the last changes, as the
     * master may have them only in its memory. Without a pair there is nothing to do
     */
    async #prepareForPair() {
        const pair = (0, redundancy_1.getPair)(this);
        this.#isOwnDatabase = !!pair?.syncRecords && !!pair.role && pair.role !== 'single' && this.#hasOwnDatabase();
        if (pair?.role === 'slave') {
            const { dockerMysql, dbtype } = this.config;
            if (this.#isOwnDatabase) {
                pair.receiveCommands?.();
                this.log.info('This host is the slave of the redundant pair and writes into its own database too');
                if (dockerMysql?.enabled) {
                    await pair.startContainers?.();
                }
                return;
            }
            await pair.rememberChanges?.();
            const driver = { mysql: 'mysql2', postgresql: 'pg', mssql: 'mssql', sqlite: 'sqlite3' }[dockerMysql?.enabled ? 'mysql' : dbtype];
            // connect() reports a missing one
            await (0, optional_drivers_1.importDriver)(driver).catch(() => undefined);
        }
        await pair?.whenActive?.();
    }
    /** Whether each host of the redundant pair has a database of its own */
    #hasOwnDatabase() {
        const { dockerMysql, dbtype, host, socketPath, fileName } = this.config;
        if (dockerMysql?.enabled) {
            return true;
        }
        if (dbtype === 'sqlite') {
            // only one process may write into the same file
            return !(0, networkDrive_1.isOnNetworkDrive)(this.getSqlLiteDir(fileName));
        }
        return ((0, redundancy_1.hasOwnDatabase)({ host, socketPath: dbtype === 'mysql' ? socketPath : undefined }) ||
            DATABASE_SETTINGS.some(setting => (0, redundancy_1.getPair)(this)?.isHostSpecific?.(setting)));
    }
    /**
     * Execute a statement
     *
     * @param statement the statement
     * @returns the rows
     */
    #execute(statement) {
        this.#debugStatement(statement);
        return new Promise((resolve, reject) => this.borrowClientFromPool((err, client) => {
            if (err || !client) {
                this.returnClientToPool(client);
                return reject(err || new Error('No client'));
            }
            client.execute(statement, (err, rows) => {
                this.returnClientToPool(client);
                if (err) {
                    reject(err);
                }
                else {
                    resolve(rows || []);
                }
            });
        }));
    }
    /** Get the access to the values of this host for the other host of the redundant pair */
    #createRecordStore() {
        const isPending = (id) => Object.keys(this.sqlDPs[id]?.inFlight || {}).length > 0;
        return new recordStore_1.SqlRecordStore({
            ownSource: `system.adapter.${this.namespace}`,
            getDbName: () => this.config.dbname,
            ignoresDuplicates: () => this.config.dbtype !== 'mssql',
            getStatements: () => this.sqlFuncs,
            execute: statement => this.#execute(statement),
            flush: async (name) => {
                await new Promise((resolve, reject) => this.storeCached(name, err => (err ? reject(err) : resolve())));
                for (let i = 0; i < 100 && isPending(name); i++) {
                    await new Promise(resolve => setTimeout(resolve, 50));
                }
            },
            getOldestPending: () => {
                const rows = Object.values(this.sqlDPs).flatMap(({ list, inFlight }) => [
                    ...(list?.slice(0, 1) ?? []),
                    ...Object.values(inFlight ?? {}).flatMap(part => part.slice(0, 1)),
                ]);
                return rows.length ? Math.min(...rows.map(({ state }) => state.ts)) : null;
            },
            isNew: () => !!this.#isNewDatabase,
            getDatapoint: async (name, type) => {
                this.sqlDPs[name] ||= { realId: name };
                await new Promise((resolve, reject) => this.getId(name, type, err => (err ? reject(err) : resolve())));
                const { index, type: ownType } = this.sqlDPs[name];
                return { index, type: ownType };
            },
            getSource: async (name) => {
                if (!this.from[name]) {
                    await new Promise((resolve, reject) => this.getFrom(name, err => (err ? reject(err) : resolve())));
                }
                return this.from[name];
            },
            insert: (name, rows) => new Promise((resolve, reject) => this.pushValuesIntoDB(name, rows, (err, unwritten) => err || unwritten?.length ? reject(err || this.#unreachableError()) : resolve())),
            process: async ({ command, message }) => {
                if (command === 'deleteDatapoints') {
                    await this.#deleteDatapointsByName(message);
                }
                else {
                    this.processMessage({ command, message, from: OTHER_HOST });
                }
            },
        });
    }
    /**
     * Delete datapoints that the other host has deleted
     *
     * @param names their names
     */
    async #deleteDatapointsByName(names) {
        const rows = await this.#execute(this.sqlFuncs.getIdSelect(this.config.dbname));
        const victims = rows.filter(({ name }) => names.includes(name) && !this.sqlDPs[name]?.config);
        await this.#deleteDatapoints(victims.map(({ id }) => ({ index: id, count: 0 })));
        // a new datapoint of the same name gets another number
        victims.forEach(({ name }) => delete this.sqlDPs[name]);
    }
    /**
     * Get the time of the last value of each datapoint
     *
     * @param start values before are ignored
     * @param end values after are ignored
     * @returns the times per datapoint, and the ones of the last `null`
     */
    async #getLastTimestamps(start, end) {
        const result = new Map();
        for (const type of [0, 1, 2]) {
            const rows = await this.#execute(this.sqlFuncs.getLastTimestamps(this.config.dbname, dbNames[type], type, start, end));
            // PostgreSQL and MSSQL return a BIGINT as text
            const toTs = (value) => (value ? Number(value) : null);
            for (const { name, ts, null_ts } of rows) {
                result.set(name, { ts: toTs(ts), nullTs: toTs(null_ts) });
            }
        }
        return result;
    }
    /** Store everything this host has remembered as the slave of a redundant pair, and the former master had not stored */
    async #storeAllRemembered() {
        const ids = [...this.#remembered.keys()];
        if (!ids.length) {
            return;
        }
        const start = Math.min(...ids.map(id => this.#remembered.get(id).since));
        let last = null;
        for (let i = 0; !last && i < 3 && !this.finished; i++) {
            if (i) {
                await new Promise(resolve => setTimeout(resolve, 5_000));
            }
            last = await this.#getLastTimestamps(start, Date.now()).catch(e => {
                this.log.warn(`Cannot read what the former master of the redundant pair has stored: ${(0, errors_1.formatError)(e)}`);
                return null;
            });
        }
        for (const id of ids) {
            if (this.finished) {
                return;
            }
            // Without the times everything is stored: the tables ignore what they have already. Only MSSQL has some values
            // twice then
            await this.#storeRemembered(id, last?.get(id) ?? { ts: null, nullTs: null });
        }
        // what this host has remembered should not stay in the memory of a single host any longer
        await this.#waitForLookups(ids);
        this.storeCached();
        this.log.info(`Continued ${ids.length} datapoints of the former master of the redundant pair`);
    }
    /**
     * Wait until the values of the datapoints are in the buffer. After the start the type, the index and the source of a
     * value are read from the database first, and storeCached() does not see it until then.
     *
     * @param ids the datapoints
     */
    async #waitForLookups(ids) {
        const isWaiting = () => !!this.tasksReadType.length ||
            Object.values(this.isFromRunning).some(waiting => waiting?.length) ||
            ids.some(id => this.sqlDPs[id]?.isRunning?.length);
        for (let i = 0; i < 200 && !this.finished && isWaiting(); i++) {
            await new Promise(resolve => setTimeout(resolve, 50));
        }
    }
    /** If the instance has to stop right after a takeover, first store what was remembered */
    async #waitForRemembered() {
        if (this.#storingRemembered && this.#remembered.size) {
            let timer;
            const timeout = new Promise(resolve => (timer = setTimeout(resolve, 3_000)));
            await Promise.race([this.#storingRemembered, timeout]);
            clearTimeout(timer);
        }
    }
    /**
     * Store the changes of a datapoint that were remembered, and are not in the database yet
     *
     * @param id the datapoint
     * @param stored time of the last value in the database, and of the last `null`
     * @param stored.ts time of the last value
     * @param stored.nullTs time of the last `null`
     */
    async #storeRemembered(id, stored) {
        const text = this.#remembered.get(id)?.states.find(({ val }) => typeof val === 'string');
        if (text && this.sqlDPs[id]?.config && this.#knownType(id) === undefined) {
            // otherwise pushHistory() would look it up for each value, and the order would be lost
            await new Promise(resolve => this.#lookUpType(id, text, () => resolve()));
        }
        const remembered = this.#remembered.get(id);
        const sqlDP = this.sqlDPs[id];
        this.#remembered.delete(id);
        if (!remembered || !sqlDP?.config) {
            return;
        }
        const { config } = sqlDP;
        const now = Date.now();
        const { since } = remembered;
        const maxMissingTime = (config.maxLength ? STORE_INTERVAL : 0) + 60_000;
        const { before, missing, gapEnd } = (0, redundancy_1.planReplay)(remembered, stored.ts, maxMissingTime, now);
        const from = `system.adapter.${this.namespace}`;
        // at the shared address there is always the database of the master, so this one has nothing of the time before
        const isOther = this.config.host === (0, redundancy_1.getPair)(this)?.sharedAddress;
        const isUnknown = isOther && (stored.ts ?? 0) < since;
        const isEnded = stored.ts !== null && stored.ts === stored.nullTs && this.config.writeNulls;
        const isLost = (gapEnd !== null || isUnknown) && this.config.writeNulls;
        if (isEnded) {
            // the former master has ended properly, or the last value was null
            sqlDP.state = { val: null, ts: stored.ts, lc: stored.ts };
            sqlDP.lastLogTime = stored.ts;
        }
        else if (before) {
            sqlDP.state = { ...before };
            sqlDP.lastLogTime = before.ts;
        }
        if (isLost) {
            this.pushHistory(id, { val: null, ts: since, lc: since, ack: true, q: 0x40, from });
        }
        // The time between the changes is known, so nothing has to wait for it. Only the last one may still be unstable
        const { debounceTime } = config;
        const states = debounceTime ? (0, redundancy_1.removeUnstable)(missing, debounceTime) : missing;
        const last = states.pop();
        config.debounceTime = 0;
        states.forEach(state => this.pushHistory(id, state));
        config.debounceTime = debounceTime;
        if (last) {
            this.pushHistory(id, last);
        }
        else if (isEnded || isLost) {
            // Nothing has changed since then, so the value is still the same. Without it the null would last until the
            // next change
            const state = await this.getForeignStateAsync(sqlDP.realId).catch(() => null);
            if (state && state.val !== null && this.sqlDPs[id] === sqlDP && (sqlDP.lastLogTime ?? 0) <= now) {
                const current = { ...state, ts: now, lc: now, from };
                sqlDP.state = { ...current };
                sqlDP.lastLogTime = now;
                this.pushHelper(id, current);
            }
        }
        // writing takes some time, and new values arrive meanwhile
        await new Promise(resolve => setImmediate(resolve));
    }
    async main() {
        this.setConnected(false);
        if (await this.migratePassword()) {
            // js-controller stops the instance within a few hundred ms because its object changed.
            // Starting the connection and the subscriptions in the meantime only produced "DB closed"
            // errors in the log. `delay()` never resolves once the stop has begun; if no restart comes
            // (an instance not started by js-controller, e.g. in the tests), the start goes on with
            // the plain value.
            await this.delay(3000);
        }
        // set default history if not yet set
        try {
            const obj = await this.getForeignObjectAsync('system.config');
            if (obj?.common && !obj.common.defaultHistory && (0, redundancy_1.getPair)(this)?.role !== 'slave') {
                obj.common.defaultHistory = this.namespace;
                await this.setForeignObjectAsync('system.config', obj);
                this.log.info(`Set default history instance to "${this.namespace}"`);
            }
        }
        catch (e) {
            this.log.error(`Cannot get system config: ${e}`);
        }
        if ((0, credentials_1.usesStoredCredential)(this.config) && !(await this.#applyStoredLogin())) {
            // without the chosen login there is nothing to connect with
            return;
        }
        // The MySQL and phpMyAdmin containers are declared in docker-compose.yaml and are started by
        // the docker plugin. Align the connection settings before normalising, because normalisation
        // derives multiRequests/maxConnections/writeNulls from dbtype.
        if (this.config.dockerMysql?.enabled) {
            this.applyDockerMysqlConfig(this.config);
        }
        // Normalize adapter config
        const config = this.normalizeAdapterConfig(this.config);
        // The containers publish their ports on this host, so js-controller 8 lists them as used by this instance
        void (0, usedResources_1.registerTcpPorts)(this, (0, usedResources_1.dockerTcpPorts)(config));
        this.sqlFuncs = SQLFuncs[config.dbtype];
        if (config.dockerMysql?.enabled) {
            // Check that the user 'iobroker' exists
            await this.createUserInDocker();
        }
        // A MySQL socket connection has no host, so it has to open this gate on its own - otherwise
        // the adapter would start, report nothing and never call connect() (#104).
        if (config.dbtype === 'sqlite' || this.config.host || this.config.socketPath) {
            this.connect(async () => {
                if (this.finished) {
                    return;
                }
                // `enableHistory` only writes the object and leaves the activation to `objectChange`, so
                // subscribing after the view was read left a gap: a message that arrived in between was
                // answered with `success: true` and then silently lost, because nothing delivered its
                // object change. Registering the subscription *before* the view is read closes the gap -
                // every write now either lands in the snapshot below or arrives as an object change.
                try {
                    await this.subscribeForeignObjectsAsync('*');
                }
                catch (e) {
                    this.log.error(`Cannot subscribe to objects: ${e}`);
                }
                // read all custom settings
                this.getObjectView('system', 'custom', {}, (err, doc) => {
                    if (this.finished) {
                        // stopped meanwhile: the timers started below would never be cleared
                        return;
                    }
                    let count = 0;
                    if (doc?.rows) {
                        for (let i = 0, l = doc.rows.length; i < l; i++) {
                            if (doc.rows[i].value?.[this.namespace]) {
                                let id = doc.rows[i].id;
                                const realId = id;
                                if (doc.rows[i].value[this.namespace] && doc.rows[i].value[this.namespace].aliasId) {
                                    this.aliasMap[id] = doc.rows[i].value[this.namespace].aliasId;
                                    this.log.debug(`Found Alias: ${id} --> ${this.aliasMap[id]}`);
                                    id = this.aliasMap[id];
                                }
                                let storedIndex = null;
                                let storedType = null;
                                if (this.sqlDPs[id] && this.sqlDPs[id].index !== undefined) {
                                    storedIndex = this.sqlDPs[id].index;
                                }
                                if (this.sqlDPs[id] && this.sqlDPs[id].dbType !== undefined) {
                                    storedType = this.sqlDPs[id].dbType;
                                }
                                // the view returns the whole custom container, the settings for this
                                // instance are below the namespace key
                                const config = this.normalizeCustomConfig(doc.rows[i].value[this.namespace]);
                                this.sqlDPs[id] ||= {};
                                const sqlDP = this.sqlDPs[id];
                                sqlDP.config = config;
                                sqlDP.storageTypeDetected = false;
                                if (storedIndex !== null) {
                                    sqlDP.index = storedIndex;
                                }
                                if (storedType !== null) {
                                    sqlDP.dbType = storedType;
                                }
                                if (!config || typeof config !== 'object' || config.enabled === false) {
                                    delete this.sqlDPs[id];
                                }
                                else {
                                    count++;
                                    this.log.info(`enabled logging of ${id}, Alias=${id !== realId}, ${count} points now activated`);
                                    // relogTimeout
                                    if (config.changesOnly && config.changesRelogInterval > 0) {
                                        if (sqlDP.relogTimeout) {
                                            clearTimeout(sqlDP.relogTimeout);
                                        }
                                        sqlDP.relogTimeout = setTimeout(_id => {
                                            this.sqlDPs[_id].relogTimeout = null;
                                            this.reLogHelper(_id);
                                        }, sqlDP.config.changesRelogInterval * 500 * (1 + Math.random()), id);
                                    }
                                    sqlDP.realId = realId;
                                    sqlDP.list ||= [];
                                    sqlDP.inFlight ||= {};
                                    // randomize lastCheck to avoid all datapoints to be checked at the same timepoint
                                    sqlDP.lastCheck = Date.now() - Math.floor(Math.random() * 21600000 /* 6 hours */);
                                }
                            }
                        }
                    }
                    const remembered = (0, redundancy_1.getPair)(this)?.takeChanges?.() ?? {};
                    for (const [id, { realId, config }] of Object.entries(this.sqlDPs)) {
                        if (config && remembered[realId]) {
                            this.#remembered.set(id, remembered[realId]);
                        }
                    }
                    if (this.config.writeNulls) {
                        this.writeNulls();
                    }
                    if (count < 200) {
                        Object.keys(this.sqlDPs).forEach(id => this.sqlDPs[id]?.config &&
                            !this.sqlDPs[id].realId &&
                            this.log.warn(`No realID found for ${id}`));
                        // sqlDPs is keyed by the logging ID, which is the aliasId if one is configured.
                        // Subscribe to the real state IDs - stateChange maps them back via aliasMap.
                        this.subscribeForeignStates(Object.keys(this.sqlDPs)
                            .filter(id => this.sqlDPs[id]?.config && this.sqlDPs[id].realId)
                            .map(id => this.sqlDPs[id].realId));
                    }
                    else {
                        this.subscribeAll = true;
                        this.subscribeForeignStates('*');
                    }
                    this.log.debug('Initialization done');
                    this.setConnected(true);
                    this.processStartValues();
                    this.#storingRemembered = this.#storeAllRemembered();
                    if (this.#isOwnDatabase) {
                        (0, redundancy_1.getPair)(this)?.syncRecords?.(this.#createRecordStore());
                    }
                    // store all buffered data every 10 minutes to not lost the data
                    this.bufferChecker = setInterval(() => this.storeCached(), STORE_INTERVAL);
                    if (this.#writeWindowOn()) {
                        this.#writeWindowTimer = setInterval(() => this.#writeWindow(), this.config.pgWriteWindow);
                    }
                });
            });
        }
    }
}
exports.SqlAdapter = SqlAdapter;
// If started as allInOne mode => return function to create instance
if (require.main !== module) {
    // Export the constructor in compact mode
    module.exports = (options) => new SqlAdapter(options);
}
else {
    // otherwise start the instance directly
    (() => new SqlAdapter())();
}
//# sourceMappingURL=main.js.map