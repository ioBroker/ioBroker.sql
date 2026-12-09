/**
 * The database login from the central credential storage of ioBroker (admin: Settings → Credentials,
 * admin >= 7.9). The instance stores only the ID of the credential in `credentialId`; its login and
 * password are read and decrypted on start and for "Test connection". Without an ID the adapter uses
 * `user` and `password` of its own configuration, as before.
 *
 * The subpath import does not look for js-controller, so the unit tests can load this module.
 */
import {
    getCredentialForm,
    getCredentials,
    subscribeCredentials,
    type CredentialInfo,
} from '@iobroker/adapter-core/credentials';
import type { SqlAdapterConfigTyped } from '../types';

/** User and password for the database server */
export interface DbLogin {
    user: string;
    password: string;
}

/**
 * Whether the login of this configuration comes from a stored credential. SQLite needs no login, and the
 * MySQL container of the docker plugin has a login of its own (`applyDockerMysqlConfig()`).
 *
 * @param config the configuration of the instance or of "Test connection"
 */
export function usesStoredCredential(
    config: Partial<Pick<SqlAdapterConfigTyped, 'credentialId' | 'dbtype' | 'dockerMysql'>>,
): boolean {
    return !!config.credentialId && config.dbtype !== 'sqlite' && !config.dockerMysql?.enabled;
}

/**
 * The database login of a credential.
 *
 * @param credential the credential with its decrypted fields
 * @throws {Error} if the credential is not a login, e.g. an API key
 */
export function toDbLogin(credential: CredentialInfo<Record<string, unknown>>): DbLogin {
    const values = credential.values || {};
    if (getCredentialForm(values) !== 'login' || typeof values.login !== 'string') {
        throw new Error(`"${credential.id}" is not a login with user and password`);
    }
    const password = values.password;
    return {
        user: values.login,
        password: typeof password === 'string' || typeof password === 'number' ? String(password) : '',
    };
}

/**
 * Read and decrypt the database login of a stored credential.
 *
 * @param adapter the adapter instance, which decrypts with the system secret
 * @param id the ID of the credential, e.g. `system.credentials.mysql`
 * @throws {Error} if the credential does not exist or is not a login
 */
export async function readDbLogin(adapter: ioBroker.Adapter, id: string): Promise<DbLogin> {
    return toDbLogin(await getCredentials<Record<string, unknown>>(adapter, id));
}

/**
 * Call `onChange` when the login of a credential is changed, e.g. to connect with the new one. A change that
 * leaves user and password as they are is ignored, a deleted credential or one that is no login only
 * logged: the open connection keeps working until the next start.
 *
 * @param adapter the adapter instance
 * @param id the ID of the credential
 * @param used the login the adapter connected with, `null` if it could not be read
 * @param onChange called once the login differs from `used`
 * @returns a function that ends the subscription
 */
export function watchDbLogin(
    adapter: ioBroker.Adapter,
    id: string,
    used: DbLogin | null,
    onChange: () => void,
): Promise<() => Promise<void>> {
    return subscribeCredentials<Record<string, unknown>>(adapter, id, (_id, credential) => {
        if (!credential) {
            adapter.log.warn(`The credential "${id}" with the database login was deleted`);
            return;
        }
        let login: DbLogin;
        try {
            login = toDbLogin(credential);
        } catch (e) {
            adapter.log.error(`Cannot use the changed credential: ${e instanceof Error ? e.message : String(e)}`);
            return;
        }
        if (!used || login.user !== used.user || login.password !== used.password) {
            onChange();
        }
    });
}
