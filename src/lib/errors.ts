// Only the first few sub-errors of an AggregateError are rendered - a DNS name with many A/AAAA
// records would otherwise produce a log line of arbitrary length.
const MAX_NESTED_ERRORS = 5;
const MAX_DEPTH = 3;

/**
 * Error names that say nothing about the cause. `Error` is the default of every `new Error()`, and
 * `AggregateError` is just the box Node puts the real connect errors into - neither belongs in a log
 * line. A driver-specific name like `ConnectionError` or a `TypeError` is kept, it does tell something.
 */
const GENERIC_ERROR_NAMES = ['Error', 'AggregateError'];

/** Fields drivers put on their errors that are worth showing when the message alone says nothing */
const DETAIL_FIELDS = ['code', 'errno', 'syscall', 'address', 'port', 'sqlMessage'] as const;

/**
 * Render an error as one readable line.
 *
 * `String(err)` is not good enough for connection errors: Node's happy-eyeballs connect (and with it
 * every driver that opens a TCP socket) rejects with an `AggregateError` whose own `message` is empty,
 * so `toString()` degrades to a bare "AggregateError" and the actual reason - "connect ECONNREFUSED
 * 127.0.0.1:3306" for each address that was tried - stays hidden in `err.errors`. Unwrap that array,
 * unwrap `err.cause`, and append the driver's error code when the message does not contain it already.
 *
 * @param err whatever was caught or handed to a callback
 * @param depth recursion depth, used internally for nested errors
 * @returns a non-empty, single-line description
 */
export function formatError(err: unknown, depth = 0): string {
    if (err === null || err === undefined) {
        return 'Unknown error';
    }
    if (typeof err === 'string') {
        return err || 'Unknown error';
    }
    if (typeof err === 'number' || typeof err === 'boolean' || typeof err === 'bigint') {
        return String(err);
    }
    if (typeof err !== 'object') {
        // symbol or function - nothing sensible to print
        return Object.prototype.toString.call(err);
    }

    const error = err as Record<string, any>;
    const message = typeof error.message === 'string' ? oneLine(error.message) : '';
    const name = typeof error.name === 'string' && error.name ? error.name : '';

    let text = '';
    if (name && !GENERIC_ERROR_NAMES.includes(name)) {
        text = message ? `${name}: ${message}` : name;
    } else {
        text = message;
    }

    // AggregateError: the reason is in `errors`, not in `message`
    if (Array.isArray(error.errors) && error.errors.length && depth < MAX_DEPTH) {
        const details: string[] = [];
        for (const nested of error.errors.slice(0, MAX_NESTED_ERRORS)) {
            const nestedText = describeNested(nested, depth + 1);
            // both stacks of a happy-eyeballs connect fail the same way more often than not
            if (nestedText && !details.includes(nestedText)) {
                details.push(nestedText);
            }
        }
        if (error.errors.length > MAX_NESTED_ERRORS) {
            details.push(`and ${error.errors.length - MAX_NESTED_ERRORS} more`);
        }
        if (details.length) {
            text = text ? `${text}: ${details.join('; ')}` : details.join('; ');
        }
    }

    for (const field of DETAIL_FIELDS) {
        const value = error[field];
        if ((typeof value === 'string' && value) || typeof value === 'number') {
            if (!text.includes(String(value))) {
                text = text ? `${text} (${field}: ${value})` : `${field}: ${value}`;
            }
        }
    }

    if (error.cause !== undefined && error.cause !== null && depth < MAX_DEPTH) {
        const cause = formatError(error.cause, depth + 1);
        if (cause && !text.includes(cause)) {
            text = text ? `${text}; caused by ${cause}` : cause;
        }
    }

    if (!text) {
        // nothing but an empty shell - show what it actually holds
        try {
            const json = JSON.stringify(error);
            if (json && json !== '{}') {
                return json;
            }
        } catch {
            // circular or non-serializable - fall through
        }
        return name || Object.prototype.toString.call(error);
    }

    return text;
}

/**
 * Squeeze all whitespace into single spaces, so a multi-line driver message stays one log line
 *
 * @param text the text to normalize
 * @returns the text without line breaks
 */
function oneLine(text: string): string {
    return text.replace(/\s+/g, ' ').trim();
}

/**
 * Describe one sub-error of an AggregateError: the message alone if there is one, because it usually
 * already carries the code ("connect ECONNREFUSED 127.0.0.1:3306").
 *
 * @param err the nested error
 * @param depth current recursion depth
 * @returns a short description of the nested error
 */
function describeNested(err: unknown, depth: number): string {
    if (err && typeof err === 'object') {
        const nested = err as Record<string, any>;
        const message = typeof nested.message === 'string' ? oneLine(nested.message) : '';
        if (message) {
            const code = typeof nested.code === 'string' ? nested.code : '';
            return code && !message.includes(code) ? `${message} (${code})` : message;
        }
    }
    return formatError(err, depth);
}

/**
 * The message for a datapoint that has the counter option on but is not stored as a number.
 *
 * Built here rather than inline so it can be unit tested, and because the point of
 * https://github.com/ioBroker/ioBroker.sql/issues/320 is the wording: the old text was
 * `Counter must have type "number"!` with no indication of *which* datapoint, which left people
 * searching their configuration for a year. The ID and the actual type are what make it
 * actionable, and the sentence says what to change.
 *
 * @param id the state ID of the misconfigured datapoint
 * @param storageType how the datapoint is stored, e.g. 'String' - may be a raw number if unmapped
 */
export function counterTypeMismatch(id: string, storageType: string | number | undefined): string {
    return (
        `Counter must have type "number", but "${id}" is stored as "${storageType ?? 'unknown'}". ` +
        `Change the storage type of this datapoint to "Number", or switch the counter option off.`
    );
}

/** Driver error codes that mean the connection itself is gone, not just this one statement */
const CONNECTION_ERROR_CODES = [
    'PROTOCOL_CONNECTION_LOST', // mysql2: server closed the socket (e.g. after wait_timeout)
    'ECONNRESET',
    'ECONNABORTED',
    'EPIPE',
    'ETIMEDOUT',
    'ECONNCLOSED', // mssql
    'ENOTOPEN', // mssql
    'ESOCKET', // mssql/tedious
    // PostgreSQL (SQLSTATE): the server has ended the session, e.g. when it shuts down or restarts, or
    // refuses connections while it starts. pg passes these to the statement that was running. Unlike
    // the severity text (see isConnectionError()), the codes do not depend on lc_messages.
    '57P01', // admin_shutdown, also pg_terminate_backend()
    '57P02', // crash_shutdown
    '57P03', // cannot_connect_now
    '57P04', // database_dropped
    '57P05', // idle_session_timeout
    '08000', // connection_exception
    '08003', // connection_does_not_exist
    '08006', // connection_failure
    // the server cannot be reached at all (while connecting)
    'ECONNREFUSED',
    'EHOSTUNREACH',
    'ENETUNREACH',
    'ENOTFOUND',
    'EAI_AGAIN',
];

/**
 * Messages of drivers that do not set a connection error code for a dead connection. They are only
 * checked for errors without `code`/`errno` (or with sqlite3's `SQLITE_MISUSE`): the text of an SQL
 * error can contain a snippet of the statement, e.g. from the `query` message, and must not count.
 */
const CONNECTION_ERROR_MESSAGES = [
    /closed state/i, // mysql2: "Can't add new command when connection is in closed state"
    /not queryable/i, // pg: "Client was closed and is not queryable"
    /connection terminated/i, // pg
    /database is closed/i, // sqlite3: SQLITE_MISUSE
];

/**
 * Whether a statement failed because its connection is unusable, so the client must not go back
 * into the pool.
 *
 * The `error` event of the driver connection is not enough to detect this: mysql2 hands the
 * "connection lost" error to the callback of the statement that is running at that moment and does
 * not emit `error` on the connection then. Every later statement fails with "Can't add new command
 * when connection is in closed state" - through the callback again - so a client that lost its
 * connection while a statement was running stayed in the pool forever and failed every write.
 *
 * @param err the error a driver passed to the callback of a statement
 * @returns true if the connection behind the statement is gone
 */
export function isConnectionError(err: unknown): boolean {
    if (!err || typeof err !== 'object') {
        return false;
    }
    const error = err as { fatal?: unknown; severity?: unknown; code?: unknown; errno?: unknown; message?: unknown };
    // mysql2 marks every error after which the connection cannot be used as fatal
    if (error.fatal === true) {
        return true;
    }
    // pg: the server ends the session after every FATAL or PANIC error, e.g. 57P01 when the backend is
    // terminated. pg notices that only when the socket closes a moment later, so the client went back
    // into the pool, and the next statement on it failed with "Connection terminated unexpectedly".
    // pg takes the severity from the localized field, so a server with e.g. Russian messages does not
    // send "FATAL"; the codes in CONNECTION_ERROR_CODES cover the usual cases there.
    if (error.severity === 'FATAL' || error.severity === 'PANIC') {
        return true;
    }
    if (typeof error.code === 'string' && CONNECTION_ERROR_CODES.includes(error.code)) {
        return true;
    }
    const withoutCode = (error.code === undefined && error.errno === undefined) || error.code === 'SQLITE_MISUSE';
    return (
        withoutCode &&
        typeof error.message === 'string' &&
        CONNECTION_ERROR_MESSAGES.some(re => re.test(error.message as string))
    );
}
