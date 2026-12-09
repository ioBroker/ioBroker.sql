"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.usesStoredCredential = usesStoredCredential;
exports.toDbLogin = toDbLogin;
exports.readDbLogin = readDbLogin;
exports.watchDbLogin = watchDbLogin;
/**
 * The database login from the central credential storage of ioBroker (admin: Settings → Credentials,
 * admin >= 7.9). The instance stores only the ID of the credential in `credentialId`; its login and
 * password are read and decrypted on start and for "Test connection". Without an ID the adapter uses
 * `user` and `password` of its own configuration, as before.
 *
 * The subpath import does not look for js-controller, so the unit tests can load this module.
 */
const credentials_1 = require("@iobroker/adapter-core/credentials");
/**
 * Whether the login of this configuration comes from a stored credential. SQLite needs no login, and the
 * MySQL container of the docker plugin has a login of its own (`applyDockerMysqlConfig()`).
 *
 * @param config the configuration of the instance or of "Test connection"
 */
function usesStoredCredential(config) {
    return !!config.credentialId && config.dbtype !== 'sqlite' && !config.dockerMysql?.enabled;
}
/**
 * The database login of a credential.
 *
 * @param credential the credential with its decrypted fields
 * @throws {Error} if the credential is not a login, e.g. an API key
 */
function toDbLogin(credential) {
    const values = credential.values || {};
    if ((0, credentials_1.getCredentialForm)(values) !== 'login' || typeof values.login !== 'string') {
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
async function readDbLogin(adapter, id) {
    return toDbLogin(await (0, credentials_1.getCredentials)(adapter, id));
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
function watchDbLogin(adapter, id, used, onChange) {
    return (0, credentials_1.subscribeCredentials)(adapter, id, (_id, credential) => {
        if (!credential) {
            adapter.log.warn(`The credential "${id}" with the database login was deleted`);
            return;
        }
        let login;
        try {
            login = toDbLogin(credential);
        }
        catch (e) {
            adapter.log.error(`Cannot use the changed credential: ${e instanceof Error ? e.message : String(e)}`);
            return;
        }
        if (!used || login.user !== used.user || login.password !== used.password) {
            onChange();
        }
    });
}
//# sourceMappingURL=credentials.js.map