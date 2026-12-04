import type { SqlAdapterConfigTyped } from '../types';

/**
 * Reports the TCP ports that the MySQL and phpMyAdmin containers publish on this host to js-controller (from 8.0
 * on), which lists the ports used by the instances of a host (`system.host.<host>.usedResources.tcpPort`), so admin
 * shows which ports are occupied.
 *
 * The adapter declares its resources itself (`common.declareUsedResources: true`). Otherwise js-controller would
 * take `native.port` as occupied, which is the port of the database server the adapter connects to: on another
 * host, or of a database server that is not part of ioBroker. Without containers, nothing is reported.
 *
 * Older js-controllers do not have these functions, then nothing is reported.
 */

/** Feature of js-controller, which keeps the registry of the used resources (since 8.0) */
const USED_RESOURCES_FEATURE = 'CONTROLLER_USED_RESOURCES';

/** A TCP port as js-controller stores it */
export interface TcpPortData {
    port: number;
    bind?: string;
}

/** The functions of js-controller 8, which are not in the types of the older versions */
interface ResourceAdapter {
    registerUsedResource?: (type: 'tcpPort', data: TcpPortData) => Promise<void>;
    supportsFeature?: (feature: string) => boolean;
}

/** A port of the configuration with the default of docker-compose.yaml */
function toPort(port: string | number | undefined, defaultPort: number): number {
    return parseInt(String(port || defaultPort), 10) || defaultPort;
}

/**
 * The TCP ports the enabled containers publish on this host, with the defaults of docker-compose.yaml
 *
 * @param config the configuration of the instance
 */
export function dockerTcpPorts(config: Pick<SqlAdapterConfigTyped, 'dockerMysql' | 'dockerPhpMyAdmin'>): TcpPortData[] {
    const ports: TcpPortData[] = [];
    if (config.dockerMysql?.enabled) {
        ports.push({ port: toPort(config.dockerMysql.port, 3306), bind: config.dockerMysql.bind || '127.0.0.1' });
    }
    if (config.dockerPhpMyAdmin?.enabled) {
        ports.push({
            port: toPort(config.dockerPhpMyAdmin.port, 8080),
            bind: config.dockerPhpMyAdmin.bind || '127.0.0.1',
        });
    }
    return ports;
}

/**
 * Registers the TCP ports as used by this instance.
 *
 * @param adapter the adapter instance
 * @param ports the ports to register
 * @returns how many ports were registered
 */
export async function registerTcpPorts(adapter: ioBroker.Adapter, ports: TcpPortData[]): Promise<number> {
    const resourceAdapter = adapter as unknown as ResourceAdapter;
    // A js-controller without the registry would not answer at all, so every call would wait for its timeout
    if (
        !ports.length ||
        typeof resourceAdapter.registerUsedResource !== 'function' ||
        typeof resourceAdapter.supportsFeature !== 'function' ||
        !resourceAdapter.supportsFeature.call(adapter, USED_RESOURCES_FEATURE)
    ) {
        return 0;
    }
    let registered = 0;
    for (const data of ports) {
        try {
            await resourceAdapter.registerUsedResource.call(adapter, 'tcpPort', data);
            registered++;
        } catch (err: unknown) {
            // only an overview for the user, the adapter works without it
            adapter.log.warn(`Cannot report the used port ${data.port} to js-controller: ${(err as Error).message}`);
        }
    }
    return registered;
}
