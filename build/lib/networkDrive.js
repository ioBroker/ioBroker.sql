"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.isOnNetworkDrive = isOnNetworkDrive;
const node_fs_1 = require("node:fs");
const node_path_1 = require("node:path");
/** File systems of other computers. The ones of `fuse` without a name are mostly such ones too, e.g. WebDAV */
const NETWORK_TYPES = /^(nfs4?|cifs|smb3|smbfs|ceph|afs|9p|fuse|fuse\.(sshfs|rclone|glusterfs|s3fs|curlftpfs|davfs2?))$/;
/**
 * Whether a file is on another computer, so the instance on the other host of a redundant pair can have the same one
 *
 * @param file the file, it may not exist
 * @param mountsFile where the file systems are listed, only for tests
 */
function isOnNetworkDrive(file, mountsFile = '/proc/self/mountinfo') {
    let dir = (0, node_path_1.dirname)(file);
    let text;
    try {
        text = (0, node_fs_1.readFileSync)(mountsFile, 'utf8');
    }
    catch {
        // another system than Linux
        return false;
    }
    try {
        dir = (0, node_fs_1.realpathSync)(dir);
    }
    catch {
        // it does not exist yet
    }
    let best = { dir: '', type: '' };
    for (const line of text.split('\n')) {
        const [mount, filesystem] = line.split(' - ');
        // spaces are written as octal numbers
        const mountDir = mount
            .split(' ')[4]
            ?.replace(/\\([0-7]{3})/g, (_, code) => String.fromCharCode(parseInt(code, 8)));
        const isIn = mountDir && (dir === mountDir || dir.startsWith(mountDir.replace(/\/*$/, '/')));
        // the last one hides the ones before
        if (isIn && filesystem && mountDir.length >= best.dir.length) {
            best = { dir: mountDir, type: filesystem.split(' ')[0] };
        }
    }
    return NETWORK_TYPES.test(best.type);
}
//# sourceMappingURL=networkDrive.js.map