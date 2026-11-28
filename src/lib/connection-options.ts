import type { MySQLOptions } from './optional-drivers';
import type { SqlAdapterConfigTyped } from '../types';

export type { MySQLOptions };

/**
 * Build the mysql2 connection options for a configuration.
 *
 * `socketPath` wins over host and port: mysql2 connects through the unix socket and ignores them,
 * so passing them on would only make the logged options and the error messages misleading. A unix
 * socket is the only way to reach a database on the Docker host from a container on a macvlan
 * network, and it is faster than TCP on the same machine. See
 * https://github.com/ioBroker/ioBroker.sql/issues/104
 *
 * This lives outside `main.ts` on purpose: importing `main.ts` pulls in `@iobroker/adapter-core`,
 * which calls `process.exit(10)` at module load time when js-controller cannot be resolved. That
 * makes anything importing it unusable as a plain unit test, because js-controller is not a
 * dependency of this repository - the integration suite installs it into `tmp/` at runtime.
 *
 * @param config the normalized adapter configuration
 */
export function buildMySQLOptions(config: SqlAdapterConfigTyped): MySQLOptions {
    const ssl = config.encrypt ? { rejectUnauthorized: !!config.rejectUnauthorized } : undefined;

    if (config.socketPath) {
        return {
            socketPath: config.socketPath,
            user: config.user || '',
            password: config.password || '',
            ssl,
        };
    }

    return {
        host: config.host, // needed for PostgreSQL , MySQL
        user: config.user || '',
        password: config.password || '',
        port: config.port || undefined,
        ssl,
    };
}

/**
 * Split the host of the MS SQL settings into server and port.
 *
 * The host may carry the port (`db.example:1433`). It used to be cut at the first colon, so an IPv6
 * address like `2001:db8::1` became the server `2001` with the port `NaN` (#587). An IPv6 address
 * with a port is written in brackets: `[2001:db8::1]:1433`.
 *
 * @param server the host as configured
 * @returns the server without port, and the port if one was given
 */
export function splitServer(server: string): { server: string; port?: number } {
    // [2001:db8::1]:1433 or [2001:db8::1]
    const bracketed = /^\[([^\]]+)\](?::(\d+))?$/.exec(server);
    if (bracketed) {
        return bracketed[2] ? { server: bracketed[1], port: parseInt(bracketed[2], 10) } : { server: bracketed[1] };
    }
    // host:port - with more than one colon it is an IPv6 address without port
    const parts = server.split(':');
    if (parts.length === 2 && /^\d+$/.test(parts[1])) {
        return { server: parts[0], port: parseInt(parts[1], 10) };
    }
    return { server };
}
