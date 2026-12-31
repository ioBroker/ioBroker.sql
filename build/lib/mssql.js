"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.getNameColumnTypes = getNameColumnTypes;
exports.setNameColumnTypes = setNameColumnTypes;
exports.init = init;
exports.destroy = destroy;
exports.getFirstTs = getFirstTs;
exports.getIdCounts = getIdCounts;
exports.getTableSize = getTableSize;
exports.insert = insert;
exports.retention = retention;
exports.getLastTimestamps = getLastTimestamps;
exports.getIdSelect = getIdSelect;
exports.getIdInsert = getIdInsert;
exports.getIdUpdate = getIdUpdate;
exports.getFromSelect = getFromSelect;
exports.getFromInsert = getFromInsert;
exports.getCounterDiff = getCounterDiff;
exports.getHistory = getHistory;
exports.getCounterRows = getCounterRows;
exports.deleteMarkers = deleteMarkers;
exports.deleteFromTable = deleteFromTable;
exports.deleteDatapoint = deleteDatapoint;
exports.update = update;
exports.getRawEntries = getRawEntries;
exports.getRawEntriesCount = getRawEntriesCount;
const sql_string_1 = require("./sql-string");
/**
 * Per database: the `name` columns that are still `varchar` (tables created before #588, unless converted by hand).
 *
 * Such a column keeps only the code page of its collation: `alias.0.Кухня` is stored as `alias.0.?????`. A plain
 * literal is converted the same way and finds that row. With an `N'...'` literal SQL Server converts the column to
 * `nvarchar` instead, the row is not found, the insert stores `?????` again, the select after it finds nothing, and
 * every value of the datapoint is lost while `datapoints` grows. So these columns keep plain literals.
 */
const varcharNames = new Map();
/**
 * Statement that reads the type of the `name` columns of `datapoints` and `sources` (see `setNameColumnTypes()`).
 *
 * @param dbName name of the database
 */
function getNameColumnTypes(dbName) {
    const db = (0, sql_string_1.quoteMsIdentifier)(dbName);
    return (`SELECT t.name AS tbl, TYPE_NAME(c.user_type_id) AS type FROM ${db}.sys.columns c ` +
        `JOIN ${db}.sys.tables t ON t.object_id = c.object_id ` +
        `WHERE c.name = 'name' AND t.name IN ('datapoints', 'sources');`);
}
/**
 * Remember which `name` columns of a database are still `varchar`, from the rows of `getNameColumnTypes()`.
 *
 * @param dbName name of the database
 * @param rows the rows returned by `getNameColumnTypes()`
 */
function setNameColumnTypes(dbName, rows) {
    const varchar = new Set();
    for (const row of rows) {
        if ((row.tbl === 'datapoints' || row.tbl === 'sources') && !String(row.type).toLowerCase().startsWith('n')) {
            varchar.add(row.tbl);
        }
    }
    varcharNames.set(dbName, varchar);
}
/**
 * A name as literal for the `name` column of `table`: `N'...'` for `nvarchar`, plain for a `varchar` column of an
 * older table (see `varcharNames`).
 *
 * @param dbName name of the database
 * @param table `datapoints` or `sources`
 * @param name the name
 */
function nameLiteral(dbName, table, name) {
    return varcharNames.get(dbName)?.has(table) ? (0, sql_string_1.quoteSqlString)(name) : (0, sql_string_1.quoteNString)(name);
}
/**
 * `nvarchar` keeps every character: `varchar` stores only the code page of the collation, so `alias.0.Кухня`
 * or an emoji came back as `?`. The collation compares case-sensitively like ioBroker IDs (#588); `_SC`
 * makes 4-byte characters (emojis) compare as one character. Trailing spaces are still ignored by `=` (SQL
 * Server pads every comparison), so `pickRowByName()` keeps `alias.0.Tor` and `alias.0.Tor ` apart.
 */
const NAME = 'nvarchar(255) COLLATE Latin1_General_100_CS_AS_SC';
/**
 * Statements that create the database (unless it exists already) and the tables of the adapter.
 *
 * Only new tables get `NAME` and `nvarchar(max)` for `ts_string`; existing tables are not changed. The README
 * explains how to convert them by hand. The same holds for `val` of the numbers: `FLOAT` (8 bytes, about 15
 * digits) instead of `REAL` (4 bytes, about 7 digits: 12345.678 came back as 12345.677734375, #587).
 *
 * @param dbName name of the database
 * @param doNotCreateDatabase the database was created outside the adapter (e.g. by a hoster)
 */
function init(dbName, doNotCreateDatabase) {
    const db = (0, sql_string_1.quoteMsIdentifier)(dbName);
    const commands = [
        `CREATE TABLE ${db}.dbo.sources     (id INTEGER NOT NULL PRIMARY KEY IDENTITY(1,1), name ${NAME});`,
        `CREATE TABLE ${db}.dbo.datapoints  (id INTEGER NOT NULL PRIMARY KEY IDENTITY(1,1), name ${NAME}, type INTEGER);`,
        `CREATE TABLE ${db}.dbo.ts_number   (id INTEGER, ts BIGINT, val FLOAT, ack BIT, _from INTEGER, q INTEGER);`,
        `CREATE INDEX i_id on ${db}.dbo.ts_number (id, ts);`,
        `CREATE TABLE ${db}.dbo.ts_string   (id INTEGER, ts BIGINT, val nvarchar(max), ack BIT, _from INTEGER, q INTEGER);`,
        `CREATE INDEX i_id on ${db}.dbo.ts_string (id, ts);`,
        `CREATE TABLE ${db}.dbo.ts_bool     (id INTEGER, ts BIGINT, val BIT,  ack BIT, _from INTEGER, q INTEGER);`,
        `CREATE INDEX i_id on ${db}.dbo.ts_bool (id, ts);`,
        `CREATE TABLE ${db}.dbo.ts_counter  (id INTEGER, ts BIGINT, val FLOAT);`,
        `CREATE INDEX i_id on ${db}.dbo.ts_counter (id, ts);`,
    ];
    if (!doNotCreateDatabase) {
        commands.unshift(`CREATE DATABASE ${db};`);
    }
    return commands;
}
/**
 * Statements for "Reset DB".
 *
 * @param dbName name of the database
 * @param doNotCreateDatabase the database was created outside the adapter: only the adapter's tables are dropped,
 *   because the adapter could not create the database again and other tables in it would be lost.
 */
function destroy(dbName, doNotCreateDatabase) {
    const db = (0, sql_string_1.quoteMsIdentifier)(dbName);
    const commands = [
        `DROP TABLE ${db}.dbo.ts_counter;`,
        `DROP TABLE ${db}.dbo.ts_number;`,
        `DROP TABLE ${db}.dbo.ts_string;`,
        `DROP TABLE ${db}.dbo.ts_bool;`,
        `DROP TABLE ${db}.dbo.sources;`,
        `DROP TABLE ${db}.dbo.datapoints;`,
    ];
    if (!doNotCreateDatabase) {
        commands.push(`DROP DATABASE ${db};`);
        // needs ALTER SERVER STATE, which a user of an existing (hosted) database usually lacks
        commands.push('DBCC FREEPROCCACHE;');
    }
    return commands;
}
function getFirstTs(dbName, table) {
    const db = (0, sql_string_1.quoteMsIdentifier)(dbName);
    return `SELECT id, MIN(ts) AS ts FROM ${db}.dbo.${table} GROUP BY id;`;
}
/**
 * Count the rows and the covered time range per datapoint index.
 *
 * One query per table instead of one per datapoint: a database that has collected data for years
 * holds thousands of datapoints, and `GROUP BY id` lets the engine do the work in a single pass.
 *
 * @param dbName name of the database
 * @param table the time series table to summarize
 */
function getIdCounts(dbName, table) {
    const db = (0, sql_string_1.quoteMsIdentifier)(dbName);
    return `SELECT id, COUNT(*) AS cnt, MIN(ts) AS first_ts, MAX(ts) AS last_ts FROM ${db}.dbo.${table} GROUP BY id;`;
}
/**
 * Average bytes per row and total bytes of one time series table.
 *
 * There is no portable way to ask for the size of the rows belonging to a single datapoint, so the
 * statistics multiply this average by the row count. The result is an estimate and has to be
 * presented as one.
 *
 * @param dbName name of the database
 * @param table the time series table to measure
 */
function getTableSize(dbName, table) {
    const db = (0, sql_string_1.quoteMsIdentifier)(dbName);
    // Pages are 8 KB; used_page_count covers data and indexes.
    return `SELECT CASE WHEN SUM(p.row_count) > 0 THEN SUM(p.used_page_count) * 8192 / SUM(p.row_count) ELSE 0 END AS avg_row_length, SUM(p.used_page_count) * 8192 AS total_bytes FROM ${db}.sys.dm_db_partition_stats p WHERE p.object_id = OBJECT_ID(${(0, sql_string_1.quoteNString)(`${db}.dbo.${table}`)}) AND p.index_id IN (0, 1);`;
}
function insert(dbName, index, values) {
    const db = (0, sql_string_1.quoteMsIdentifier)(dbName);
    const insertValues = {};
    values.forEach(original => {
        // work on a copy: the caller keeps `state` as the reference value for "record changes only" (#295),
        // so writing the SQL literal back into it would make the next equal value look like a change
        const value = { ...original, state: { ...original.state } };
        // state, from, db
        insertValues[value.table] ||= [];
        if (!value.state || value.state.val === null || value.state.val === undefined) {
            value.state.val = 'NULL';
        }
        else if (value.table === 'ts_string') {
            value.state.val = (0, sql_string_1.quoteNString)(value.state.val);
        }
        else if (value.table === 'ts_bool') {
            value.state.val = (0, sql_string_1.boolOrNull)(value.state.val, true);
        }
        else if (value.table === 'ts_number' || value.table === 'ts_counter') {
            value.state.val = (0, sql_string_1.numberOrNull)(value.state.val);
        }
        if (value.table === 'ts_counter') {
            insertValues[value.table].push(`(${index}, ${value.state.ts}, ${value.state.val})`);
        }
        else {
            insertValues[value.table].push(`(${index}, ${value.state.ts}, ${value.state.val}, ${value.state.ack ? 1 : 0}, ${value.from || 0}, ${value.state.q || 0})`);
        }
    });
    const query = [];
    // The other dialects suppress duplicate (id, ts) rows here so that importing history does not
    // abort a whole batch. MS SQL has no equivalent: init() creates plain CREATE INDEX, not a unique
    // index, so no uniqueness conflict can occur in the first place - duplicates are already inserted
    // silently. Making the index unique would only affect new installations and would turn today's
    // silent duplicates into hard errors, so the insert is deliberately left unguarded.
    for (const table in insertValues) {
        if (table === 'ts_counter') {
            while (insertValues[table].length) {
                query.push(`INSERT INTO ${db}.dbo.ts_counter (id, ts, val) VALUES ${insertValues[table].splice(0, 500).join(',')};`);
            }
        }
        else {
            while (insertValues[table].length) {
                query.push(`INSERT INTO ${db}.dbo.${table} (id, ts, val, ack, _from, q) VALUES ${insertValues[table].splice(0, 500).join(',')};`);
            }
        }
    }
    return query;
}
function retention(dbName, index, table, retention) {
    const db = (0, sql_string_1.quoteMsIdentifier)(dbName);
    const d = new Date();
    d.setSeconds(-retention);
    let query = `DELETE FROM ${db}.dbo.${table} WHERE`;
    query += ` id=${index}`;
    query += ` AND ts < ${d.getTime()}`;
    query += ';';
    return query;
}
/**
 * The time of the last value of every datapoint of a type, and the one of the last `null`. The subqueries use the index
 * of the table, a join would read all values
 *
 * @param dbName name of the database
 * @param table table with the values of this type
 * @param type type of the datapoints
 * @param start values before are ignored
 * @param end values after are ignored
 */
function getLastTimestamps(dbName, table, type, start, end) {
    const db = (0, sql_string_1.quoteMsIdentifier)(dbName);
    const last = `SELECT MAX(t.ts) FROM ${db}.dbo.${table} t WHERE t.id=d.id AND t.ts>=${start} AND t.ts<=${end}`;
    return `SELECT d.name AS name, (${last}) AS ts, (${last} AND t.val IS NULL) AS null_ts FROM ${db}.dbo.datapoints d WHERE d.type=${type};`;
}
function getIdSelect(dbName, name) {
    const db = (0, sql_string_1.quoteMsIdentifier)(dbName);
    if (!name) {
        return `SELECT id, type, name FROM ${db}.dbo.datapoints;`;
    }
    return `SELECT id, type, name FROM ${db}.dbo.datapoints WHERE name=${nameLiteral(dbName, 'datapoints', name)};`;
}
function getIdInsert(dbName, name, type) {
    const db = (0, sql_string_1.quoteMsIdentifier)(dbName);
    return `INSERT INTO ${db}.dbo.datapoints (name, type) VALUES(${nameLiteral(dbName, 'datapoints', name)}, ${type});`;
}
function getIdUpdate(dbName, id, type) {
    const db = (0, sql_string_1.quoteMsIdentifier)(dbName);
    return `UPDATE ${db}.dbo.datapoints SET type=${type} WHERE id=${id};`;
}
function getFromSelect(dbName, name) {
    const db = (0, sql_string_1.quoteMsIdentifier)(dbName);
    if (name) {
        return `SELECT id, name FROM ${db}.dbo.sources WHERE name=${nameLiteral(dbName, 'sources', name)};`;
    }
    return `SELECT id, name FROM ${db}.dbo.sources;`;
}
function getFromInsert(dbName, values) {
    const db = (0, sql_string_1.quoteMsIdentifier)(dbName);
    return `INSERT INTO ${db}.dbo.sources (name) VALUES(${nameLiteral(dbName, 'sources', values)});`;
}
function getCounterDiff(dbName, options) {
    const db = (0, sql_string_1.quoteMsIdentifier)(dbName);
    // Take first real value after start
    const subQueryStart = `SELECT TOP 1 val, ts FROM ${db}.dbo.ts_number WHERE ${db}.dbo.ts_number.id=${options.index} AND ${db}.dbo.ts_number.ts>=${options.start} AND ${db}.dbo.ts_number.ts<${options.end} AND ${db}.dbo.ts_number.val IS NOT NULL ORDER BY ${db}.dbo.ts_number.ts ASC`;
    // Take last real value before the end
    const subQueryEnd = `SELECT TOP 1 val, ts FROM ${db}.dbo.ts_number WHERE ${db}.dbo.ts_number.id=${options.index} AND ${db}.dbo.ts_number.ts>=${options.start} AND ${db}.dbo.ts_number.ts<${options.end} AND ${db}.dbo.ts_number.val IS NOT NULL ORDER BY ${db}.dbo.ts_number.ts DESC`;
    // Take last value before start
    const subQueryFirst = `SELECT TOP 1 val, ts FROM ${db}.dbo.ts_number WHERE ${db}.dbo.ts_number.id=${options.index} AND ${db}.dbo.ts_number.ts< ${options.start} ORDER BY ${db}.dbo.ts_number.ts DESC`;
    // Take next value after end
    const subQueryLast = `SELECT TOP 1 val, ts FROM ${db}.dbo.ts_number WHERE ${db}.dbo.ts_number.id=${options.index} AND ${db}.dbo.ts_number.ts>=${options.end} ORDER BY ${db}.dbo.ts_number.ts ASC`;
    // get values from counters where counter values changed. No ORDER BY here: T-SQL forbids it in a
    // union member without TOP, and the outer ORDER BY sorts the combined result anyway.
    const subQueryCounterChanges = `SELECT val, ts FROM ${db}.dbo.ts_counter WHERE ${db}.dbo.ts_counter.id=${options.index} AND ${db}.dbo.ts_counter.ts>${options.start} AND ${db}.dbo.ts_counter.ts<${options.end} AND ${db}.dbo.ts_counter.val IS NOT NULL`;
    // Same shape as the other dialects: DISTINCT over the union, ordered by ts in the OUTER query -
    // sendResponseCounter consumes the rows positionally, so the order must be guaranteed here.
    return (`SELECT DISTINCT a.ts, a.val FROM ((${subQueryFirst})\n` +
        `UNION ALL (${subQueryStart})\n` +
        `UNION ALL (${subQueryEnd})\n` +
        `UNION ALL (${subQueryLast})\n` +
        `UNION ALL (${subQueryCounterChanges})) a ORDER BY a.ts;`);
}
function getHistory(dbName, table, options) {
    const db = (0, sql_string_1.quoteMsIdentifier)(dbName);
    let query = 'SELECT * FROM (SELECT ';
    if ((!options.start && options.count) || (options.aggregate === 'none' && options.count)) {
        query += ` TOP ${options.count}`;
    }
    query += ` ts, val${options.index === null ? `, ${table}.id as id` : ''}${options.ack ? `, ack` : ''}${options.from ? `, ${db}.dbo.sources.name as 'from'` : ''}${options.q ? `, q` : ''} FROM ${db}.dbo.${table}`;
    // LEFT JOIN: a value stored without `from` has `_from` = 0, which has no row in `sources`.
    // With an INNER JOIN, such values were missing from every query that asked for `from`.
    if (options.from) {
        query += ` LEFT OUTER JOIN ${db}.dbo.sources ON ${db}.dbo.sources.id=${db}.dbo.${table}._from`;
    }
    let where = '';
    if (options.index !== null) {
        where += ` ${db}.dbo.${table}.id=${options.index}`;
    }
    if (options.end) {
        where += `${where ? ` AND` : ''} ${db}.dbo.${table}.ts < ${options.end}`;
    }
    if (options.start) {
        where += `${where ? ` AND` : ''} ${db}.dbo.${table}.ts >= ${options.start}`;
    }
    if ((!options.start && options.count) || (options.aggregate === 'none' && options.count)) {
        where += ` ORDER BY ts`;
        if ((!options.start && options.count) ||
            (options.aggregate === 'none' && options.count && options.returnNewestEntries)) {
            where += ` DESC`;
        }
        else {
            where += ` ASC`;
        }
    }
    where += `) AS t`;
    if (options.start) {
        // add last value before start
        let subQuery;
        let subWhere;
        subQuery = ` SELECT TOP 1 ts, val${options.index === null ? `, ${table}.id as id` : ''}${options.ack ? `, ack` : ''}${options.from ? `, ${db}.dbo.sources.name as 'from'` : ''}${options.q ? `, q` : ''} FROM ${db}.dbo.${table}`;
        if (options.from) {
            subQuery += ` LEFT OUTER JOIN ${db}.dbo.sources ON ${db}.dbo.sources.id=${db}.dbo.${table}._from`;
        }
        subWhere = '';
        if (options.index !== null) {
            subWhere += ` ${db}.dbo.${table}.id=${options.index}`;
        }
        if (options.ignoreNull) {
            //subWhere += (subWhere ? ` AND` : '') + ` val <> NULL`;
        }
        subWhere += `${subWhere ? ` AND` : ''} ${db}.dbo.${table}.ts < ${options.start}`;
        if (subWhere) {
            subQuery += ` WHERE ${subWhere}`;
        }
        subQuery += ` ORDER BY ${db}.dbo.${table}.ts DESC`;
        where += ` UNION ALL SELECT * FROM (${subQuery}) a`;
        // add next value after end
        subQuery = ` SELECT TOP 1 ts, val${options.index === null ? `, ${table}.id as id` : ''}${options.ack ? `, ack` : ''}${options.from ? `, ${db}.dbo.sources.name as 'from'` : ''}${options.q ? `, q` : ''} FROM ${db}.dbo.${table}`;
        if (options.from) {
            subQuery += ` LEFT OUTER JOIN ${db}.dbo.sources ON ${db}.dbo.sources.id=${db}.dbo.${table}._from`;
        }
        subWhere = '';
        if (options.index !== null) {
            subWhere += ` ${db}.dbo.${table}.id=${options.index}`;
        }
        if (options.ignoreNull) {
            //subWhere += (subWhere ? ` AND` : '') + ` val <> NULL`;
        }
        subWhere += `${subWhere ? ` AND` : ''} ${db}.dbo.${table}.ts >= ${options.end}`;
        if (subWhere) {
            subQuery += ` WHERE ${subWhere}`;
        }
        subQuery += ` ORDER BY ${db}.dbo.${table}.ts ASC`;
        where += ` UNION ALL SELECT * FROM (${subQuery}) b`;
    }
    if (where) {
        query += ` WHERE ${where}`;
    }
    query += ` ORDER BY ts`;
    if ((!options.start && options.count) ||
        (options.aggregate === 'none' && options.count && options.returnNewestEntries)) {
        query += ` DESC`;
    }
    else {
        query += ` ASC`;
    }
    query += `;`;
    return query;
}
/**
 * The values of a counter in the order of their time. Their table has no sources and no quality
 *
 * @param dbName name of the database
 * @param index number of the datapoint
 * @param start time of the first one
 * @param end time of the last one
 * @param limit number of values at most
 */
function getCounterRows(dbName, index, start, end, limit) {
    const db = (0, sql_string_1.quoteMsIdentifier)(dbName);
    return `SELECT TOP ${limit} ts, val FROM ${db}.dbo.ts_counter WHERE id=${index} AND ts>=${start} AND ts<=${end} ORDER BY ts;`;
}
/**
 * Remove the `null` an instance has written at its start and its end
 *
 * @param dbName name of the database
 * @param table the table
 * @param index number of the datapoint
 * @param quality quality of these values
 * @param start time of the first one
 * @param end time of the last one
 */
function deleteMarkers(dbName, table, index, quality, start, end) {
    const db = (0, sql_string_1.quoteMsIdentifier)(dbName);
    return `DELETE FROM ${db}.dbo.${table} WHERE id=${index} AND ts>=${start} AND ts<=${end} AND val IS NULL AND q=${quality};`;
}
function deleteFromTable(dbName, table, index, start, end) {
    const db = (0, sql_string_1.quoteMsIdentifier)(dbName);
    let query = `DELETE FROM ${db}.dbo.${table} WHERE`;
    query += ` id=${index}`;
    if (start && end) {
        query += ` AND ${db}.dbo.${table}.ts>=${start} AND ${db}.dbo.${table}.ts<=${end}`;
    }
    else if (start) {
        query += ` AND ${db}.dbo.${table}.ts=${start}`;
    }
    query += ';';
    return query;
}
/**
 * Remove one row from the `datapoints` lookup table.
 *
 * Used by the cleanup: deleting only the values would leave the ID behind, so it would keep
 * showing up in the statistics with zero rows.
 *
 * @param dbName name of the database
 * @param index the integer key of the datapoint
 */
function deleteDatapoint(dbName, index) {
    const db = (0, sql_string_1.quoteMsIdentifier)(dbName);
    return `DELETE FROM ${db}.dbo.datapoints WHERE id=${index};`;
}
function update(dbName, index, originalState, from, table) {
    const db = (0, sql_string_1.quoteMsIdentifier)(dbName);
    // copy, so the caller's state object is not changed (see insert())
    const state = { ...originalState };
    if (!state || state.val === null || state.val === undefined) {
        state.val = 'NULL';
    }
    else if (table === 'ts_bool') {
        state.val = (0, sql_string_1.boolOrNull)(state.val, true);
    }
    else if (table === 'ts_string') {
        state.val = (0, sql_string_1.quoteNString)(state.val);
    }
    else if (table === 'ts_number' || table === 'ts_counter') {
        state.val = (0, sql_string_1.numberOrNull)(state.val);
    }
    let query = `UPDATE ${db}.dbo.${table} SET `;
    const vals = [];
    if (state.val !== undefined) {
        vals.push(`val=${state.val}`);
    }
    if (state.q !== undefined) {
        vals.push(`q=${state.q}`);
    }
    if (from !== undefined) {
        vals.push(`_from=${from}`);
    }
    if (state.ack !== undefined) {
        vals.push(`ack=${state.ack ? 1 : 0}`);
    }
    query += vals.join(', ');
    query += ` WHERE id=${index} AND ts=${state.ts};`;
    return query;
}
function rawEntriesWhere(dbName, table, index, options) {
    const db = (0, sql_string_1.quoteMsIdentifier)(dbName);
    let where = `${db}.dbo.${table}.id=${index}`;
    if (options.start) {
        where += ` AND ${db}.dbo.${table}.ts>=${options.start}`;
    }
    if (options.end) {
        where += ` AND ${db}.dbo.${table}.ts<=${options.end}`;
    }
    return where;
}
function getRawEntries(dbName, table, index, options) {
    const db = (0, sql_string_1.quoteMsIdentifier)(dbName);
    return (`SELECT ${db}.dbo.${table}.ts, ${db}.dbo.${table}.val, ${db}.dbo.${table}.ack, ${db}.dbo.${table}.q, ${db}.dbo.sources.name AS 'from' FROM ${db}.dbo.${table}` +
        ` LEFT OUTER JOIN ${db}.dbo.sources ON ${db}.dbo.sources.id=${db}.dbo.${table}._from` +
        ` WHERE ${rawEntriesWhere(dbName, table, index, options)}` +
        ` ORDER BY ${db}.dbo.${table}.ts ${options.sort === 'asc' ? 'ASC' : 'DESC'}` +
        ` OFFSET ${options.offset} ROWS FETCH NEXT ${options.limit} ROWS ONLY;`);
}
function getRawEntriesCount(dbName, table, index, options) {
    const db = (0, sql_string_1.quoteMsIdentifier)(dbName);
    return `SELECT COUNT(*) AS total FROM ${db}.dbo.${table} WHERE ${rawEntriesWhere(dbName, table, index, options)};`;
}
//# sourceMappingURL=mssql.js.map