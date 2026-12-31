/**
 * An instance collects values in the memory before it writes them. In a redundant pair of js-controller they would be
 * lost if the master fails. So the instance on the slave remembers the changes of the last minutes, and stores what is
 * missing as soon as its host is the master.
 */

/** The last changes of a state, from js-controller */
export interface RememberedChanges {
    /** Since when there are all changes, in ms */
    since: number;
    /** The changes, the oldest one first */
    states: ioBroker.State[];
    /** The last change before `since`. Missing if this host has not seen one */
    before?: ioBroker.State;
}

/** The values of a state, for the other host */
export interface RecordedSeries {
    /** ID, it is the same on both hosts */
    id: string;
    /** Everything else that is needed to store the values */
    [attribute: string]: unknown;
}

/** One of its values */
export interface RecordedValue {
    /** Time in ms */
    ts: number;
    /** Everything else that is stored with it */
    [attribute: string]: unknown;
}

/** Access to the values of this host, see js-controller */
export interface RecordStore {
    /** Get all states with values */
    getSeries(): Promise<RecordedSeries[]>;
    /** Get values in the order of their time, for the other host */
    read(id: string, start: number, end: number, limit: number): Promise<RecordedValue[]>;
    /** Store values of the other host, if they are not there yet */
    write(series: RecordedSeries, values: RecordedValue[]): Promise<void>;
    /** Until when all values are stored */
    getStoredUntil(): number;
    /** Called before the first values of a state are written */
    beforeFill?(series: RecordedSeries, start: number, end: number): Promise<void>;
    /** Do a change of the other host */
    applyChange?(change: any): Promise<void>;
}

/** The part of `adapter.redundancy` that is used here. The types of js-controller do not have it yet */
export interface PairInfo {
    /** `single` is a host without a pair */
    role?: 'single' | 'master' | 'slave';
    /** Address the devices use, it is always on the master. Null on a host without a pair */
    sharedAddress?: string | null;
    /** Resolves as soon as this host is the master, on a host without a pair at once */
    whenActive?: () => Promise<void>;
    /** Get changes with `ack: false` on the slave too */
    receiveCommands?: () => void;
    /** Remember the changes of all states with settings for this instance on the slave */
    rememberChanges?: () => Promise<void>;
    /** Get them, per ID of the state */
    takeChanges?: () => Record<string, RememberedChanges>;
    /** Whether both hosts have another value for a setting */
    isHostSpecific?: (setting: string) => boolean;
    /** Start the containers of this instance on the slave too */
    startContainers?: () => Promise<void>;
    /** Get the values of the times this host was off from the other one, if both have a database of their own */
    syncRecords?: (store: RecordStore) => void;
    /** Tell the other host a change that only the instance on the master knows */
    changeRecords?: (change: unknown) => void;
}

/** What to do with the remembered changes of a state */
export interface Replay {
    /** The last change before the missing ones, null if it is not known */
    before: ioBroker.State | null;
    /** The changes that are not stored, the oldest one first */
    missing: ioBroker.State[];
    /** From this time on the changes are known, but some before may be lost. Null if nothing is lost */
    gapEnd: number | null;
}

/**
 * Get what js-controller knows about the redundant pair
 *
 * @param adapter the adapter
 * @returns undefined with an older js-controller
 */
export function getPair(adapter: unknown): PairInfo | undefined {
    return (adapter as { redundancy?: PairInfo }).redundancy;
}

/**
 * Find out which of the remembered changes are not stored yet
 *
 * @param changes the remembered changes
 * @param storedTs time of the last stored value, null if there is none in this time
 * @param maxBufferTime how long the former master may have kept values only in its memory, in ms
 * @param now the current time
 */
export function planReplay(
    { since, states, before }: RememberedChanges,
    storedTs: number | null,
    maxBufferTime: number,
    now = Date.now(),
): Replay {
    const isStored = ({ ts }: ioBroker.State): boolean => storedTs !== null && ts <= storedTs;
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
export function removeUnstable(states: ioBroker.State[], debounceTime: number): ioBroker.State[] {
    const stable: ioBroker.State[] = [];
    let last: ioBroker.State | null = null;
    for (const state of states) {
        if (last && state.ts - last.ts < debounceTime) {
            // the same value again does not start the time from the beginning
            last = state.ts === state.lc ? state : last;
        } else {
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
export function hasOwnDatabase(config: { host?: string; socketPath?: string; isInDocker?: boolean }): boolean {
    const { host, socketPath, isInDocker } = config;
    return !isInDocker && (!!socketPath || (!!host && (OWN_HOST.test(host.trim()) || host.startsWith('/'))));
}
