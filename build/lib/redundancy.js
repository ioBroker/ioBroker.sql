"use strict";
/**
 * An instance collects values in the memory before it writes them. In a redundant pair of js-controller they would be
 * lost if the master fails. So the instance on the slave remembers the changes of the last minutes, and stores what is
 * missing as soon as its host is the master.
 */
Object.defineProperty(exports, "__esModule", { value: true });
exports.getPair = getPair;
exports.planReplay = planReplay;
exports.removeUnstable = removeUnstable;
exports.hasOwnDatabase = hasOwnDatabase;
/**
 * Get what js-controller knows about the redundant pair
 *
 * @param adapter the adapter
 * @returns undefined with an older js-controller
 */
function getPair(adapter) {
    return adapter.redundancy;
}
/**
 * Find out which of the remembered changes are not stored yet
 *
 * @param changes the remembered changes
 * @param storedTs time of the last stored value, null if there is none in this time
 * @param maxBufferTime how long the former master may have kept values only in its memory, in ms
 * @param now the current time
 */
function planReplay({ since, states, before }, storedTs, maxBufferTime, now = Date.now()) {
    const isStored = ({ ts }) => storedTs !== null && ts <= storedTs;
    const isComplete = since <= now - maxBufferTime || (storedTs !== null && storedTs >= since);
    return {
        before: states.filter(isStored).at(-1) ?? before ?? null,
        missing: states.filter(state => !isStored(state)),
        gapEnd: isComplete ? null : since,
    };
}
/**
 * Remove the values that were not stable for the debounce time. The timer that does it for new values cannot be used,
 * as all changes come at once
 *
 * @param states the changes, the oldest one first
 * @param debounceTime how long a value has to be stable, in ms
 * @returns the others. Nobody knows yet whether the last one is stable
 */
function removeUnstable(states, debounceTime) {
    const stable = [];
    let last = null;
    for (const state of states) {
        if (last && state.ts - last.ts < debounceTime) {
            // the same value again does not start the time from the beginning
            last = state.ts === state.lc ? state : last;
        }
        else {
            if (last) {
                stable.push(last);
            }
            last = state;
        }
    }
    return last ? [...stable, last] : stable;
}
/** Addresses of the own host */
const OWN_HOST = /^(localhost|127(\.\d{1,3}){3}|::1|\[::1])$/i;
/**
 * Whether the database is on the same host as the adapter, and runs there on the slave of a redundant pair too. Then
 * every host has its own one, and the instance on the slave writes into it all the time
 *
 * @param config settings of the database
 * @param config.host address of the server, or the directory of its socket
 * @param config.socketPath path of a socket that is used instead
 * @param config.isInDocker whether the instance starts the database itself. It only does it on the master
 */
function hasOwnDatabase(config) {
    const { host, socketPath, isInDocker } = config;
    return !isInDocker && (!!socketPath || (!!host && (OWN_HOST.test(host.trim()) || host.startsWith('/'))));
}
//# sourceMappingURL=redundancy.js.map