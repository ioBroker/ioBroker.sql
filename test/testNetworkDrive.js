const assert = require('node:assert');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { isOnNetworkDrive } = require('../build/lib/networkDrive');

// In a redundant pair every host has its own SQLite file, except if it is on a drive that both hosts use
describe('Test network drives', function () {
    let dir;
    let mounts;

    before(function () {
        dir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'sql-mounts-')));
        mounts = path.join(dir, 'mountinfo');
        const line = (point, type) => `36 35 98:0 / ${point} rw,noatime shared:1 - ${type} source rw`;
        fs.writeFileSync(
            mounts,
            [
                line('/', 'ext4'),
                line('/mnt/nas', 'nfs4'),
                line('/mnt/my\\040share', 'cifs'),
                line('/mnt/nas/local', 'ext4'),
                line('/mnt/usb', 'fuseblk'),
                line('/mnt/cloud', 'fuse.rclone'),
                line('/mnt/twice', 'ext4'),
                line('/mnt/twice', 'cifs'),
                line(`${dir}/target`, 'nfs'),
                '',
            ].join('\n'),
        );
    });

    after(() => fs.rmSync(dir, { recursive: true, force: true }));

    it('knows what is on another computer', function () {
        for (const [file, expected] of [
            ['/opt/iobroker/iobroker-data/sqlite/sqlite.db', false],
            ['/mnt/nas/sqlite.db', true],
            ['/mnt/nas/a/b/sqlite.db', true],
            ['/mnt/nas2/sqlite.db', false],
            ['/mnt/my share/sqlite.db', true],
            ['/mnt/nas/local/sqlite.db', false],
            // a disk with NTFS
            ['/mnt/usb/sqlite.db', false],
            ['/mnt/cloud/sqlite.db', true],
            ['/mnt/twice/sqlite.db', true],
        ]) {
            assert.strictEqual(isOnNetworkDrive(file, mounts), expected, file);
        }
    });

    it('follows links', function () {
        if (process.platform === 'win32') {
            return this.skip();
        }
        fs.mkdirSync(path.join(dir, 'target'));
        fs.symlinkSync(path.join(dir, 'target'), path.join(dir, 'link'));
        assert.strictEqual(isOnNetworkDrive(path.join(dir, 'link', 'sqlite.db'), mounts), true);
    });

    it('answers no without the list, e.g. on Windows', function () {
        assert.strictEqual(isOnNetworkDrive('/mnt/nas/sqlite.db', path.join(dir, 'missing')), false);
    });
});
