"""
D4N distributed end-to-end tests: restoring the write cache from disk when an RGW restarts.
Non-versioned bucket, write cache on, remote put on.

Runs against the same live setup as test_rgw_d4n_nonversioned.py (two RGWs with the D4N filter,
sharing one FoundationDB block directory, RGW1 replicating to RGW2 synchronously), and restarts
RGW1 through RGWInstance.restart() (d4n_test_config.py). The RGWs must run on this host, with pid
files the tests can read, and with rgw_d4n_l1_evict_cache_on_start=false.

On start, LFUDAPolicy::init() walks the cache directory (SSDDriver::restore_blocks_objects()) and,
for each dirty block file, rebuilds the object entry that the cleaning cycle works from
(obj_callback in LFUDAPolicy::init()). The entry is restored:
  - INIT, to be written back, when the HEAD in the directory is valid and the file is not marked
    invalid;
  - INVALID, to be removed by do_delete(), when the file has user.rgw.invalid=1, when the HEAD in
    the directory is a tombstone (invalid), or when there is no HEAD in the directory (its size is
    rebuilt from the block files).

rgw_d4n_cache_cleaning_interval is a startup option, so it cannot be lowered at runtime. Each test
sets up the cache with the long interval the setup runs with (nothing is written back), then
restarts RGW1 with --rgw_d4n_cache_cleaning_interval=<D4N_RESTORE_CLEANING_INTERVAL>, so that the
restored entries are cleaned, and checks the result. RGW1 is restarted with its original command
line when the test ends. While RGW1 runs with the short interval, every dirty object in its cache
is cleaned, not only the test's.

The cleaning cycle of an RGW works on its own entries and updates only its own cache files: the
replica on RGW2 is left as it is (RGW1 is only removed as a holder of the replaced or deleted
blocks in the directory, and the blocks it writes back are marked clean in the directory).

The tests:
  1. a dirty object survives a restart (still dirty, cached, readable, not in the backend), and the
     restored entry is written back;
  2. an object overwritten while dirty: the replaced version, marked invalid on disk, is restored
     INVALID and removed (all of its blocks, although the new version is smaller), never written
     back; the new version is written back;
  3. a dirty object deleted, with the invalid mark missing from its files (a crash after the
     delete committed in the directory): restored INVALID from the tombstoned HEAD and removed;
  4. a dirty object whose HEADs are gone from the directory (a crash in do_delete() after the
     directory commit and before the files were removed): restored INVALID, with its size rebuilt
     from the block files, and removed;
  5. as 2, with the invalid mark missing from the replaced version's files (a crash after the
     overwrite committed in the directory): the replaced version is still removed, never written
     back, and the new version is written back;
  6. (D4NVersionedRestoreTest, versioned bucket) three dirty versions are restored and written back
     oldest first: the backend gets every version with its own data and mtime, and the latest one
     is its current version;
  7. (D4NVersionedRestoreTest) a dirty version and a dirty delete marker over it are restored and
     written back in order: the backend gets a delete marker with the same version id, and it is
     the current version, so the object stays deleted;
  8-10. (D4NReplicaRestoreTest) restarts of RGW2, which holds the dirty replica: RGW2 writes it back
     (RGW1 then only marks its own copy clean, no second write); RGW2 only marks it clean when RGW1
     already wrote it back; RGW2 removes it when the object was deleted and removed by RGW1.
  11-13. (D4NCrashRestoreTest) RGW1 killed (SIGKILL) instead of stopped: a dirty object is restored
     and written back as after a clean stop; a PUT interrupted by the kill leaves either the whole
     object (written back) or nothing of it on RGW1, in the directory or in the backend; a write-back
     interrupted by the kill (cleaning lease held) is completed after the restart.
  14-17. (D4NSuspendedRestoreTest, versioning-suspended bucket) a dirty "null" version is restored
     and written back as the backend's "null" version; a dirty "null" delete marker is written back
     as a "null" delete marker; a dirty "null" version keeps its own metadata when versioning was
     enabled again and a newer version written; a "null" version overwritten while dirty is removed.
  18-19. (D4NSuspendedRestoreTest) as 17, and a "null" version replaced by a "null" delete marker, with
     the invalid mark missing from the replaced version's files: restored INVALID from its tombstoned
     "_:<version>_<name>" HEAD and removed, never written back.
  20-21. (D4NVersionedRestoreTest) a dirty delete marker deleted by its version id, with a crash in
     do_delete() after its directory commit (its HEADs gone, its cached HEAD still there, with or
     without the invalid mark): the cached HEAD is restored INVALID and removed, never written back.

Run from the build directory, with the cluster and both RGWs up:
  python3 ../src/test/rgw/test_rgw_d4n_restore.py -v
See d4n_test_config.py for the environment variables and the S3 user prerequisite.
"""

import datetime
import os
import re
import signal
import subprocess
import threading
import unittest

import botocore

import d4n_test_config as cfg
import d4n_test_utils as u


class RestoreTestBase(unittest.TestCase):
    """Setup and helpers shared by the restore tests of a non-versioned bucket (no tests of its own):
    each test starts with one dirty object written on RGW1 and replicated to RGW2."""

    @classmethod
    def setUpClass(cls):
        cls.rgw1, cls.rgw2 = cfg.RGW1, cfg.RGW2
        cls._check_rgw_config()

        cls.c1 = u.make_client(cls.rgw1)
        cls.c2 = u.make_client(cls.rgw2)
        for rgw, client in ((cls.rgw1, cls.c1), (cls.rgw2, cls.c2)):
            try:
                client.list_buckets()
            except botocore.exceptions.ClientError as e:
                raise AssertionError(
                    f'{rgw}: S3 credentials rejected ({e}); create the user first, see '
                    f'd4n_test_config.py') from e

        cls.bucket = u.unique_name('d4n-restore')
        cls.c1.create_bucket(Bucket=cls.bucket)
        cls.bucket_id = u.bucket_id(cls.bucket)
        cls.db = u.open_fdb()

    @classmethod
    def tearDownClass(cls):
        u.delete_bucket_and_versions(cls.c1, cls.bucket)

    @classmethod
    def _check_rgw_config(cls):
        """Reads each RGW's live D4N settings; skips the suite if the setup does not match."""
        cls.cache_dir = {}
        cls.address = {}
        problems = []
        for rgw in (cls.rgw1, cls.rgw2):
            try:
                get = rgw.config_get
                cls.cache_dir[rgw.label] = get('rgw_d4n_l1_datacache_persistent_path')
                cls.address[rgw.label] = get('rgw_d4n_local_rgw_address')
                expected = {
                    'rgw_filter': 'd4n',
                    'rgw_d4n_directory_type': 'fdb',
                    'd4n_writecache_enabled': 'true',
                    'rgw_d4n_remote_put': 'true',
                    'rgw_d4n_async_remote_put': 'false',
                    'rgw_d4n_l1_evict_cache_on_start': 'false',
                }
                for option, value in expected.items():
                    actual = get(option)
                    if actual != value:
                        problems.append(f'{rgw}: {option}={actual}, expected {value}')
                interval = int(get('rgw_d4n_cache_cleaning_interval'))
                if interval < cfg.MIN_CLEANING_INTERVAL:
                    problems.append(f'{rgw}: rgw_d4n_cache_cleaning_interval={interval}, needs >= '
                                    f'{cfg.MIN_CLEANING_INTERVAL} so that nothing is written back '
                                    f'before a test restarts RGW1 (was RGW1 left running with the '
                                    f'short interval of an interrupted run?)')
            except Exception as e:  # admin socket missing, RGW not running, ...
                problems.append(f'{rgw}: cannot read config through {rgw.asok}: {e}')
        if not problems:
            remote = cls.rgw1.config_get('rgw_d4n_remote_cache_address')
            if remote != cls.address[cls.rgw2.label]:
                problems.append(f'{cls.rgw1}: rgw_d4n_remote_cache_address={remote}, expected '
                                f'RGW2 ({cls.address[cls.rgw2.label]})')
            for rgw in (cls.rgw1, cls.rgw2):
                pid = rgw.pid()
                if pid is None or not os.access(f'/proc/{pid}/cmdline', os.R_OK):
                    problems.append(f'{rgw}: cannot restart it: no readable running pid in '
                                    f'{rgw.pid_file}')
        if problems:
            raise unittest.SkipTest('D4N setup does not match this suite:\n  ' + '\n  '.join(problems))

    # --- per test ------------------------------------------------------------------------

    def setUp(self):
        self.key = u.unique_name('obj')
        self.data = u.random_bytes(cfg.OBJECT_SIZE)
        self.etag = self.c1.put_object(Bucket=self.bucket, Key=self.key, Body=self.data)['ETag']
        self.version = self.latest_version()
        self.assert_cached_on(self.rgw1, self.version, self.data, dirty=True)
        self.assert_cached_on(self.rgw2, self.version, self.data, dirty=True)
        self.assert_dirty_in_directory(self.version, self.data, (self.rgw1, self.rgw2))
        self.assert_in_backend(self.key, False)

    # --- restarts ------------------------------------------------------------------------

    def restart_rgw1(self):
        """Restarts RGW1 as it runs (long cleaning interval): it restores its cache from disk and
        writes nothing back."""
        self.rgw1.restart()

    def restart_with_cleaning(self, rgw, kill_signal=signal.SIGTERM):
        """Restarts rgw with a short cleaning interval: it restores its cache from disk and cleans
        the restored entries. rgw is restarted with its original command line when the test ends.
        kill_signal=signal.SIGKILL stops it as a crash would."""
        self.addCleanup(self._restore_original, rgw)
        rgw.restart([f'--rgw_d4n_cache_cleaning_interval={cfg.RESTORE_CLEANING_INTERVAL}'],
                    kill_signal=kill_signal)

    def restart_rgw1_with_cleaning(self):
        self.restart_with_cleaning(self.rgw1)

    @staticmethod
    def _restore_original(rgw):
        if rgw.extra_args:
            rgw.restart()

    def wait_for(self, predicate, what):
        self.assertTrue(u.wait_until(predicate, timeout=cfg.CLEANING_TIMEOUT, interval=1),
                        f'timed out after {cfg.CLEANING_TIMEOUT}s waiting for {what}')

    # --- helpers -------------------------------------------------------------------------

    def entries(self, key=None):
        return u.object_dir_entries(self.db, self.bucket_id, key or self.key)

    def plain_head(self, entries, key=None):
        """The plain-name HEAD (the "latest" pointer), or None."""
        return u.plain_head(entries, self.bucket_id, key or self.key)

    def null_head(self, entries, key=None):
        """The "_:null_<name>" HEAD, which mirrors the plain-name HEAD in a non-versioned bucket."""
        want = f'{u.url_encode(self.bucket_id)}#{u.url_encode("_:null_" + (key or self.key))}/block/0/0'
        return next((e for e in entries if e.key == want), None)

    def latest_version(self, dirty=True):
        """The D4N version of the current object: the plain-name HEAD's version. The plain-name HEAD
        and the "_:null_" HEAD are valid, name the same version, and are dirty iff dirty."""
        entries = self.entries()
        head = self.plain_head(entries)
        self.assertIsNotNone(head, f'no plain-name HEAD for {self.key}')
        self.assertTrue(head.get('version'), head)
        null = self.null_head(entries)
        self.assertIsNotNone(null, f'no "_:null_" HEAD for {self.key}')
        for h in (head, null):
            self.assertFalse(h.flag('invalid'), h)
            self.assertFalse(h.flag('deleteMarker'), h)
            self.assertEqual(h.flag('dirty'), dirty, h)
            self.assertEqual(h.get('version'), head.get('version'), h)
        return head.get('version')

    def blocks_on(self, rgw, version):
        return u.cached_blocks(self.cache_dir[rgw.label], self.bucket_id, self.key, version)

    def xattrs_on(self, rgw, version):
        return [u.cached_xattrs(path) for _, _, path in self.blocks_on(rgw, version)]

    def clean_on(self, rgw, version):
        """Whether rgw has blocks of version and has marked them all clean (the last step of a
        write-back, LFUDAPolicy::mark_local_blocks_clean())."""
        xattrs = self.xattrs_on(rgw, version)
        return bool(xattrs) and all(x.get('user.rgw.dirty') != '1' for x in xattrs)

    def clean_on_rgw1(self, version):
        return self.clean_on(self.rgw1, version)

    def backend_tag(self):
        """The backend object's tag, which changes with every write of the object."""
        return u.radosgw_admin('object', 'stat', '--bucket', self.bucket, '--object', self.key).get('tag')

    def in_backend(self, key=None):
        """Whether the backend (RADOS, read without the D4N filter) has the object."""
        try:
            u.radosgw_admin('object', 'stat', '--bucket', self.bucket, '--object', key or self.key)
            return True
        except subprocess.CalledProcessError:
            return False

    def assert_in_backend(self, key, expected):
        self.assertEqual(self.in_backend(key), expected,
                         f'{key} {"missing from" if expected else "present in"} the backend')

    def assert_backend_object(self, data):
        """The backend has the object, with data's size and MD5."""
        stat = u.radosgw_admin('object', 'stat', '--bucket', self.bucket, '--object', self.key)
        self.assertEqual(int(stat.get('size', -1)), len(data), f'backend size of {self.key}: {stat}')
        self.assertEqual(stat.get('etag'), u.md5_hex(data), f'backend etag of {self.key}')

    def assert_get(self, client, rgw, data):
        body, _ = u.get_object(client, self.bucket, self.key)
        self.assertEqual(len(body), len(data), f'{rgw}: size of GET {self.key}')
        self.assertEqual(u.md5_hex(body), u.md5_hex(data), f'{rgw}: content of GET {self.key}')

    def assert_get_on_both(self, data):
        for rgw, client in ((self.rgw1, self.c1), (self.rgw2, self.c2)):
            with self.subTest(get_on=rgw.label):
                self.assert_get(client, rgw, data)

    def assert_no_such_key_on_both(self):
        for rgw, client in ((self.rgw1, self.c1), (self.rgw2, self.c2)):
            with self.subTest(get_on=rgw.label):
                u.assert_no_such_key(self, client, self.bucket, self.key)

    def listed(self, client):
        """(ETag, Size) of the object in a ListObjectsV2 of the bucket, or None if it is not listed
        (the whole bucket is listed: a listing with a Prefix returns nothing with the write cache
        on, a known D4N issue)."""
        for page in client.get_paginator('list_objects_v2').paginate(Bucket=self.bucket):
            for o in page.get('Contents', []):
                if o['Key'] == self.key:
                    return o['ETag'], o['Size']
        return None

    def assert_listed_on_both(self, expected):
        for rgw, client in ((self.rgw1, self.c1), (self.rgw2, self.c2)):
            with self.subTest(list_on=rgw.label):
                self.assertEqual(self.listed(client), expected, f'{rgw}: listing of {self.key}')

    def assert_cached_on(self, rgw, version, data, dirty):
        """All of data is cached on rgw as valid blocks of version, each with user.rgw.dirty set iff
        dirty."""
        cache_dir = self.cache_dir[rgw.label]
        u.assert_cached(self, rgw, cache_dir, self.bucket_id, self.key, version, data)
        for offset, length, path in self.blocks_on(rgw, version):
            xattrs = u.cached_xattrs(path)
            self.assertNotEqual(xattrs.get('user.rgw.invalid'), '1', f'{rgw}: {path} xattrs {xattrs}')
            self.assertEqual(xattrs.get('user.rgw.dirty') == '1', dirty, f'{rgw}: {path} xattrs {xattrs}')

    def assert_not_cached_on(self, rgw, version):
        self.assertEqual(self.blocks_on(rgw, version), [],
                         f'{rgw}: blocks of {self.key} version {version} are cached')

    def assert_dirty_in_directory(self, version, data, holders):
        """The version HEAD and the data block entries of version are dirty and valid, and every RGW
        in holders is a data block holder."""
        entries = self.entries()
        heads = u.version_heads(entries, self.key, version)
        self.assertTrue(heads, f'no version HEAD for {self.key} {version}')
        for head in heads:
            self.assertTrue(head.flag('dirty'), head)
            self.assertFalse(head.flag('invalid'), head)
        blocks = u.data_block_entries(entries, self.key, version)
        self.assertEqual(sum(int(b.get('size')) for b in blocks), len(data), blocks)
        addresses = {self.address[rgw.label] for rgw in holders}
        for block in blocks:
            self.assertTrue(block.flag('dirty'), block)
            self.assertFalse(block.flag('invalid'), block)
            self.assertTrue(addresses <= block.hosts, f'data block holders: {block}')

    def assert_written_back(self, version, data):
        """version was written back by RGW1: the backend has data; the plain-name, "_:null_" and
        version HEADs name version and are clean; its data block entries are clean and still held by
        both RGWs; RGW1's blocks are marked clean; RGW2's replica still has the data; GETs on both
        RGWs return data and the listing shows it."""
        self.assert_backend_object(data)
        self.assertEqual(self.latest_version(dirty=False), version)
        entries = self.entries()
        heads = u.version_heads(entries, self.key, version)
        self.assertTrue(heads, f'no version HEAD for {self.key} {version}')
        for head in heads:
            self.assertFalse(head.flag('dirty'), head)
            self.assertFalse(head.flag('invalid'), head)
        blocks = u.data_block_entries(entries, self.key, version)
        self.assertEqual(sum(int(b.get('size')) for b in blocks), len(data), blocks)
        for block in blocks:
            self.assertFalse(block.flag('dirty'), block)
            self.assertEqual(block.hosts, {self.address[self.rgw1.label], self.address[self.rgw2.label]},
                             f'data block holders: {block}')
        self.assert_cached_on(self.rgw1, version, data, dirty=False)
        u.assert_cached(self, self.rgw2, self.cache_dir[self.rgw2.label], self.bucket_id, self.key,
                        version, data)
        self.assert_get_on_both(data)
        self.assert_listed_on_both((self.etag, len(data)))

    def assert_removed_by_rgw1(self, version, data):
        """RGW1's cleaning removed version (restored INVALID, never written back): RGW1 has no blocks
        of it; its version HEAD is gone; its data block entries are still there (dirty), held by RGW2
        only; RGW2 still has its blocks, dirty."""
        self.assert_not_cached_on(self.rgw1, version)
        entries = self.entries()
        self.assertEqual(u.version_heads(entries, self.key, version), [],
                         f'version HEAD of removed {self.key} {version}')
        blocks = u.data_block_entries(entries, self.key, version)
        self.assertEqual(sum(int(b.get('size')) for b in blocks), len(data), blocks)
        for block in blocks:
            self.assertTrue(block.flag('dirty'), block)
            self.assertEqual(block.hosts, {self.address[self.rgw2.label]}, f'data block holders: {block}')
        files = self.blocks_on(self.rgw2, version)
        self.assertEqual(sum(length for _, length, _ in files), len(data),
                         f'{self.rgw2}: blocks of {self.key} {version}: {files}')
        for _, _, path in files:
            xattrs = u.cached_xattrs(path)
            self.assertEqual(xattrs.get('user.rgw.dirty'), '1', f'{self.rgw2}: {path} xattrs {xattrs}')


class D4NRestoreTest(RestoreTestBase):
    """Restarts of RGW1, the RGW that wrote the dirty object."""

    def test_dirty_object_survives_restart_and_is_written_back(self):
        """A dirty object is restored as it was by a restart of RGW1 (still dirty in the cache and in
        the directory, readable from both RGWs, listed, not in the backend). After a second restart
        with a short cleaning interval, the entry restored for it is written back."""
        self.restart_rgw1()

        self.assertEqual(self.latest_version(), self.version)
        self.assert_cached_on(self.rgw1, self.version, self.data, dirty=True)
        self.assert_cached_on(self.rgw2, self.version, self.data, dirty=True)
        self.assert_dirty_in_directory(self.version, self.data, (self.rgw1, self.rgw2))
        self.assert_in_backend(self.key, False)
        self.assert_get_on_both(self.data)
        self.assert_listed_on_both((self.etag, len(self.data)))

        self.restart_rgw1_with_cleaning()
        self.wait_for(lambda: self.in_backend() and self.clean_on_rgw1(self.version),
                      f'RGW1 to write back {self.key}')
        self.assert_written_back(self.version, self.data)

    def test_overwritten_dirty_version_restored_invalid(self):
        """v1 overwritten on RGW1 while dirty by a smaller v2: RGW1 marked v1's blocks invalid on disk.
        After a restart with a short cleaning interval, v1 is restored INVALID from that mark and
        removed, all of its blocks (its restored size must not be taken from the plain-name HEAD,
        which now names v2), and is never written back; v2 is written back."""
        v1 = self.version
        d2 = u.random_bytes(1024 * 1024)
        self.etag = self.c1.put_object(Bucket=self.bucket, Key=self.key, Body=d2)['ETag']
        v2 = self.latest_version()
        self.assertNotEqual(v2, v1)
        xattrs = self.xattrs_on(self.rgw1, v1)
        self.assertTrue(xattrs and all(x.get('user.rgw.invalid') == '1' for x in xattrs),
                        f'{self.rgw1}: blocks of replaced {v1} not marked invalid: {xattrs}')

        self.restart_rgw1_with_cleaning()
        self.wait_for(lambda: not self.blocks_on(self.rgw1, v1) and self.in_backend()
                      and self.clean_on_rgw1(v2), f'RGW1 to remove {v1} and write back {v2}')
        self.assert_removed_by_rgw1(v1, self.data)
        self.assert_written_back(v2, d2)

    def test_overwritten_dirty_version_without_invalid_mark(self):
        """As test_overwritten_dirty_version_restored_invalid, but with the invalid mark then taken off
        v1's blocks on RGW1 (as after a crash between the overwrite's directory commit and its update
        of the files): v1's blocks are dirty and unmarked, and the plain-name HEAD names v2. v1 must
        still be removed and never written back, and v2 written back: the backend ends up with v2."""
        v1 = self.version
        d2 = u.random_bytes(1024 * 1024)
        self.etag = self.c1.put_object(Bucket=self.bucket, Key=self.key, Body=d2)['ETag']
        v2 = self.latest_version()
        self.assertNotEqual(v2, v1)
        files = self.blocks_on(self.rgw1, v1)
        self.assertTrue(files, f'{self.rgw1}: no blocks of replaced {v1}')
        for _, _, path in files:
            xattrs = u.cached_xattrs(path)
            self.assertEqual(xattrs.get('user.rgw.invalid'), '1', f'{self.rgw1}: {path} xattrs {xattrs}')
            os.removexattr(path, 'user.rgw.invalid')

        self.restart_rgw1_with_cleaning()
        self.wait_for(lambda: not self.blocks_on(self.rgw1, v1) and self.in_backend()
                      and self.clean_on_rgw1(v2), f'RGW1 to remove {v1} and write back {v2}')
        self.assert_removed_by_rgw1(v1, self.data)
        self.assert_written_back(v2, d2)

    def test_deleted_dirty_object_restored_invalid_from_tombstone(self):
        """A dirty object deleted on RGW1, with the invalid mark then taken off RGW1's block files (as
        after a crash between the delete's directory commit and its update of the files): the entry
        is restored INVALID from the tombstoned plain-name HEAD and removed, with its HEADs; nothing
        is written back."""
        self.c1.delete_object(Bucket=self.bucket, Key=self.key)
        entries = self.entries()
        for name, head in (('plain-name', self.plain_head(entries)), ('"_:null_"', self.null_head(entries))):
            self.assertIsNotNone(head, f'no {name} HEAD for deleted {self.key}')
            self.assertEqual(head.get('version'), self.version, head)
            self.assertTrue(head.flag('invalid'), f'{name} HEAD of a deleted object: {head}')
        files = self.blocks_on(self.rgw1, self.version)
        for _, _, path in files:
            xattrs = u.cached_xattrs(path)
            self.assertEqual(xattrs.get('user.rgw.invalid'), '1', f'{self.rgw1}: {path} xattrs {xattrs}')
            os.removexattr(path, 'user.rgw.invalid')

        self.restart_rgw1_with_cleaning()
        self.wait_for(lambda: not self.blocks_on(self.rgw1, self.version),
                      f'RGW1 to remove {self.key} {self.version}')
        entries = self.entries()
        self.assertIsNone(self.plain_head(entries), 'plain-name HEAD of a removed deleted object')
        self.assertIsNone(self.null_head(entries), '"_:null_" HEAD of a removed deleted object')
        self.assert_removed_by_rgw1(self.version, self.data)
        self.assert_in_backend(self.key, False)
        self.assert_no_such_key_on_both()
        self.assert_listed_on_both(None)

    def test_dirty_object_without_head_restored_invalid(self):
        """A dirty object whose HEADs are gone from the directory, its blocks still on disk (as after a
        crash in do_delete() between its directory commit and the removal of the files): the entry is
        restored INVALID, its size rebuilt from the block files, and all of RGW1's blocks are removed;
        nothing is written back.
        do_delete() only runs for an object deleted while dirty, so the object is first deleted on
        RGW1: delete_obj() tombstones its HEADs, removes its bucket directory entry and its version,
        and marks the files invalid. The crash is then simulated by clearing the tombstoned HEADs."""
        self.c1.delete_object(Bucket=self.bucket, Key=self.key)
        heads = [e for e in self.entries() if e.is_head]
        self.assertEqual(len(heads), 3, f'expected plain-name, "_:null_" and version HEADs: {heads}')
        for head in heads:
            self.assertTrue(head.flag('invalid'), f'HEAD of a deleted object: {head}')
            self.db.clear(head.key.encode())
        for _, _, path in self.blocks_on(self.rgw1, self.version):
            xattrs = u.cached_xattrs(path)
            self.assertEqual(xattrs.get('user.rgw.invalid'), '1', f'{self.rgw1}: {path} xattrs {xattrs}')

        self.restart_rgw1_with_cleaning()
        self.wait_for(lambda: not self.blocks_on(self.rgw1, self.version),
                      f'RGW1 to remove {self.key} {self.version}')
        self.assertEqual([e for e in self.entries() if e.is_head], [], 'HEADs of a removed object')
        self.assert_removed_by_rgw1(self.version, self.data)
        self.assert_in_backend(self.key, False)
        self.assert_no_such_key_on_both()
        self.assert_listed_on_both(None)


class D4NCrashRestoreTest(RestoreTestBase):
    """RGW1 killed with SIGKILL, as in a crash: no shutdown path runs, so restore works from whatever
    the kill left on disk and in the directory."""

    # Large enough (16 blocks, each also sent to RGW2) for the kill to land while the PUT is running.
    CRASH_PUT_SIZE = 64 * 1024 * 1024

    def files_on(self, rgw, key):
        """Names of all files of key in rgw's cache dir, any version, temporary files included."""
        obj_dir = os.path.join(self.cache_dir[rgw.label], u.url_encode(self.bucket_id), u.url_encode(key))
        try:
            return sorted(os.listdir(obj_dir))
        except FileNotFoundError:
            return []

    @staticmethod
    def is_temp_file(name):
        """A block being written: "<version>#<offset>#<length>_<n>", renamed once complete."""
        return re.fullmatch(r'.+#\d+#\d+_\d+', name) is not None

    def test_dirty_object_survives_crash_and_is_written_back(self):
        """As test 1, with RGW1 killed instead of stopped: the dirty object is restored as it was
        (dirty in the cache and in the directory, readable from both RGWs, listed, not in the
        backend), and the entry restored for it is written back."""
        self.rgw1.restart(kill_signal=signal.SIGKILL)

        self.assertEqual(self.latest_version(), self.version)
        self.assert_cached_on(self.rgw1, self.version, self.data, dirty=True)
        self.assert_cached_on(self.rgw2, self.version, self.data, dirty=True)
        self.assert_dirty_in_directory(self.version, self.data, (self.rgw1, self.rgw2))
        self.assert_in_backend(self.key, False)
        self.assert_get_on_both(self.data)
        self.assert_listed_on_both((self.etag, len(self.data)))

        self.restart_rgw1_with_cleaning()
        self.wait_for(lambda: self.in_backend() and self.clean_on_rgw1(self.version),
                      f'RGW1 to write back {self.key}')
        self.assert_written_back(self.version, self.data)

    def test_put_interrupted_by_crash(self):
        """RGW1 is killed while it writes a PUT's blocks, then restarted with a short cleaning
        interval. Either outcome is accepted, but nothing half done may remain:
          - the PUT committed (its HEAD is in the directory): the whole object is written back;
          - it did not: there is no HEAD, nothing in the backend, the object is not readable or
            listed, RGW1 has no block file of it left (restore rebuilds an entry from the block files
            and, with no HEAD, removes them), and no data block entry names RGW1 as a holder. A
            temporary file of a block the kill interrupted is not restored, so it is not checked.
        RGW2's partial replica is not checked: RGW2 is not restarted, and runs with the long interval."""
        key = u.unique_name('crash')
        data = u.random_bytes(self.CRASH_PUT_SIZE)
        result = {}

        def put():
            try:
                result['etag'] = self.c1.put_object(Bucket=self.bucket, Key=key, Body=data)['ETag']
            except Exception as e:  # the connection is reset by the kill
                result['error'] = e

        writer = threading.Thread(target=put, daemon=True)
        writer.start()
        self.assertTrue(u.wait_until(lambda: self.files_on(self.rgw1, key) or not writer.is_alive(),
                                     timeout=cfg.CLEANING_TIMEOUT, interval=0.05),
                        f'no block of {key} written on RGW1')
        if not writer.is_alive():
            self.skipTest(f'the PUT finished before the kill: {result}')

        self.restart_with_cleaning(self.rgw1, kill_signal=signal.SIGKILL)
        writer.join(cfg.RESTART_TIMEOUT)
        self.assertIn('error', result, f'the PUT survived the kill of RGW1: {result}')

        head = u.plain_head(self.entries(key), self.bucket_id, key)
        if head is not None and not head.flag('invalid'):
            version = head.get('version')
            self.wait_for(lambda: self.in_backend(key)
                          and all(u.cached_xattrs(p).get('user.rgw.dirty') != '1'
                                  for _, _, p in u.cached_blocks(self.cache_dir[self.rgw1.label],
                                                                 self.bucket_id, key, version)),
                          f'RGW1 to write back the committed {key}')
            stat = u.radosgw_admin('object', 'stat', '--bucket', self.bucket, '--object', key)
            self.assertEqual(int(stat.get('size', -1)), len(data), f'backend size of {key}: {stat}')
            self.assertEqual(stat.get('etag'), u.md5_hex(data), f'backend etag of {key}')
            for rgw, client in ((self.rgw1, self.c1), (self.rgw2, self.c2)):
                with self.subTest(get_on=rgw.label):
                    body, _ = u.get_object(client, self.bucket, key)
                    self.assertEqual(u.md5_hex(body), u.md5_hex(data), f'{rgw}: content of GET {key}')
            return

        # A temporary file left by the kill is not restored, so not removed: deferred, it does not fail the test.
        self.wait_for(lambda: all(self.is_temp_file(f) for f in self.files_on(self.rgw1, key)),
                      f'RGW1 to remove the blocks of the uncommitted {key}: {self.files_on(self.rgw1, key)}')
        if temp := self.files_on(self.rgw1, key):
            print(f'\n  temporary files of {key} left on RGW1 (not checked): {temp}')
        entries = self.entries(key)
        self.assertEqual([e for e in entries if e.is_head], [], f'HEADs of the uncommitted {key}')
        rgw1_address = self.address[self.rgw1.label]
        for block in (e for e in entries if not e.is_head):
            self.assertNotIn(rgw1_address, block.hosts, f'RGW1 still holds a block of {key}: {block}')
        self.assert_in_backend(key, False)
        for rgw, client in ((self.rgw1, self.c1), (self.rgw2, self.c2)):
            with self.subTest(get_on=rgw.label):
                u.assert_no_such_key(self, client, self.bucket, key)
            with self.subTest(list_on=rgw.label):
                listed = [o['Key'] for page in client.get_paginator('list_objects_v2').paginate(Bucket=self.bucket)
                          for o in page.get('Contents', [])]
                self.assertNotIn(key, listed, f'{rgw}: the uncommitted {key} is listed')

    def clean_lease_held(self):
        """Whether a CLEAN lease of self.key's write-back is in FoundationDB (key d4n/leases/<bucket
        id>/<name>/<version>/CLEAN, d4n_directory_fdb.cc make_lease_key())."""
        name = u.url_encode(self.key).encode()
        return any(b'CLEAN' in kv.key and name in kv.key for kv in self.db.get_range(b'', b'\xff'))

    WRITEBACK_CRASH_CLEANING_INTERVAL = 40

    def test_writeback_interrupted_by_crash(self):
        """RGW1 is killed while it writes back a dirty object (its CLEAN lease is held), and restarted.
        Both restarts use a 40 s cleaning interval, as in production. The killed RGW's lease stays in
        the directory until its TTL runs out; the restored entry must then be written back: the
        backend has the object, its HEADs and RGW1's blocks are clean. A large object keeps the
        write-back long enough for the kill to land in it; the test is skipped if the write-back
        finishes first."""
        interval = self.WRITEBACK_CRASH_CLEANING_INTERVAL
        args = [f'--rgw_d4n_cache_cleaning_interval={interval}']
        timeout = 4 * interval + cfg.CLEANING_TIMEOUT

        self.key = u.unique_name('crash-wb')
        self.data = u.random_bytes(self.CRASH_PUT_SIZE)
        self.etag = self.c1.put_object(Bucket=self.bucket, Key=self.key, Body=self.data)['ETag']
        self.version = self.latest_version()
        self.assert_cached_on(self.rgw1, self.version, self.data, dirty=True)
        self.assert_cached_on(self.rgw2, self.version, self.data, dirty=True)
        self.assert_in_backend(self.key, False)

        self.addCleanup(self._restore_original, self.rgw1)
        self.rgw1.restart(args)
        self.assertTrue(u.wait_until(lambda: self.clean_lease_held() or self.clean_on_rgw1(self.version),
                                     timeout=timeout, interval=0.01),
                        f'RGW1 did not start the write-back of {self.key} within {timeout}s')
        if not self.clean_lease_held():
            self.skipTest(f'the write-back of {self.key} finished before the kill')

        self.rgw1.restart(args, kill_signal=signal.SIGKILL)
        self.assertTrue(u.wait_until(lambda: self.in_backend() and self.clean_on_rgw1(self.version),
                                     timeout=timeout, interval=1),
                        f'timed out after {timeout}s waiting for RGW1 to complete the interrupted '
                        f'write-back of {self.key}')
        self.assert_written_back(self.version, self.data)


class D4NReplicaRestoreTest(RestoreTestBase):
    """Restarts of RGW2, which holds the dirty replica written by RGW1's synchronous remote put and
    tracks it as a dirty entry of its own. On restore, do_writeback()'s pre-flight check of the
    version HEAD decides what RGW2 does with the replica: write it back (HEAD dirty), only mark its
    blocks clean (HEAD clean: written back by RGW1), or remove it (HEAD gone: deleted)."""

    def test_rgw2_writes_back_its_replica(self):
        """RGW2, restarted with a short cleaning interval, writes the object back from its replica
        while RGW1 still has it dirty. RGW1, restarted with cleaning afterwards, finds the version
        clean in the directory and only marks its own blocks clean: the object is not written to the
        backend a second time."""
        self.restart_with_cleaning(self.rgw2)
        self.wait_for(lambda: self.in_backend() and self.clean_on(self.rgw2, self.version),
                      f'RGW2 to write back {self.key}')
        self.assert_backend_object(self.data)
        tag = self.backend_tag()
        self.assertEqual(self.latest_version(dirty=False), self.version)
        entries = self.entries()
        for head in u.version_heads(entries, self.key, self.version):
            self.assertFalse(head.flag('dirty'), head)
        both = {self.address[self.rgw1.label], self.address[self.rgw2.label]}
        for block in u.data_block_entries(entries, self.key, self.version):
            self.assertFalse(block.flag('dirty'), block)
            self.assertEqual(block.hosts, both, f'data block holders: {block}')
        self.assert_cached_on(self.rgw2, self.version, self.data, dirty=False)
        self.assert_cached_on(self.rgw1, self.version, self.data, dirty=True)

        self.restart_rgw1_with_cleaning()
        self.wait_for(lambda: self.clean_on_rgw1(self.version), f'RGW1 to mark {self.key} clean')
        self.assertEqual(self.backend_tag(), tag, f'{self.key} written to the backend a second time')
        self.assert_written_back(self.version, self.data)

    def test_rgw2_reconciles_replica_written_back_by_rgw1(self):
        """RGW1 writes the object back; RGW2's replica stays dirty on disk. RGW2, restarted with a
        short cleaning interval, finds the version clean in the directory and only marks its replica
        clean: nothing is written to the backend again."""
        self.restart_rgw1_with_cleaning()
        self.wait_for(lambda: self.in_backend() and self.clean_on_rgw1(self.version),
                      f'RGW1 to write back {self.key}')
        tag = self.backend_tag()
        self.assert_cached_on(self.rgw2, self.version, self.data, dirty=True)

        self.restart_with_cleaning(self.rgw2)
        self.wait_for(lambda: self.clean_on(self.rgw2, self.version), f'RGW2 to mark {self.key} clean')
        self.assertEqual(self.backend_tag(), tag, f'{self.key} written to the backend a second time')
        self.assert_cached_on(self.rgw2, self.version, self.data, dirty=False)
        self.assert_written_back(self.version, self.data)

    def test_rgw2_removes_replica_of_deleted_object(self):
        """The object is deleted on RGW1 while dirty and RGW1's cleaning removes its copy and the
        object's HEADs; RGW2's replica stays dirty on disk. RGW2, restarted with a short cleaning
        interval, finds no HEAD for the version and removes its replica; nothing is written back."""
        self.c1.delete_object(Bucket=self.bucket, Key=self.key)
        self.restart_rgw1_with_cleaning()
        self.wait_for(lambda: not self.blocks_on(self.rgw1, self.version),
                      f'RGW1 to remove {self.key} {self.version}')
        self.assert_removed_by_rgw1(self.version, self.data)

        self.restart_with_cleaning(self.rgw2)
        self.wait_for(lambda: not self.blocks_on(self.rgw2, self.version),
                      f'RGW2 to remove its replica of {self.key} {self.version}')
        entries = self.entries()
        self.assertEqual([e for e in entries if e.is_head], [], 'HEADs of a removed object')
        self.assertEqual(u.data_block_entries(entries, self.key, self.version), [],
                         'data block entries of a version removed from both RGWs')
        self.assert_in_backend(self.key, False)
        self.assert_no_such_key_on_both()
        self.assert_listed_on_both(None)


class VersionedRestoreBase(unittest.TestCase):
    """Setup and helpers shared by the restore tests of a versioned bucket (no tests of its own). Same
    setup and restarts as D4NRestoreTest, with a versioned bucket of its own."""

    BUCKET_PREFIX = 'd4n-restore-ver'

    @classmethod
    def setUpClass(cls):
        cls.rgw1, cls.rgw2 = cfg.RGW1, cfg.RGW2
        RestoreTestBase._check_rgw_config.__func__(cls)
        cls.c1 = u.make_client(cls.rgw1)
        cls.c2 = u.make_client(cls.rgw2)
        cls.bucket = u.unique_name(cls.BUCKET_PREFIX)
        u.create_versioned_bucket(cls.c1, cls.bucket)
        cls.bucket_id = u.bucket_id(cls.bucket)
        cls.db = u.open_fdb()

    @classmethod
    def tearDownClass(cls):
        u.delete_bucket_and_versions(cls.c1, cls.bucket)

    def setUp(self):
        self.key = u.unique_name('obj')

    # --- helpers -------------------------------------------------------------------------

    def restart_rgw1_with_cleaning(self):
        self.addCleanup(self._restore_rgw1)
        self.rgw1.restart([f'--rgw_d4n_cache_cleaning_interval={cfg.RESTORE_CLEANING_INTERVAL}'])

    def _restore_rgw1(self):
        if self.rgw1.extra_args:
            self.rgw1.restart()

    def entries(self):
        return u.object_dir_entries(self.db, self.bucket_id, self.key)

    def blocks_on(self, rgw, version):
        return u.cached_blocks(self.cache_dir[rgw.label], self.bucket_id, self.key, version)

    def clean_on_rgw1(self, version):
        xattrs = [u.cached_xattrs(path) for _, _, path in self.blocks_on(self.rgw1, version)]
        return bool(xattrs) and all(x.get('user.rgw.dirty') != '1' for x in xattrs)

    def backend_versions(self):
        """The key's versions in the backend's bucket index (read without the D4N filter):
        {version id: index entry}."""
        return {e['instance'] or 'null': e
                for e in u.radosgw_admin('bucket', 'list', '--bucket', self.bucket)
                if e['name'] == self.key}

    def object_dir_keys(self):
        """FoundationDB keys of the key's object directory entry (its version list)."""
        prefix = b'\x01' + self.bucket_id.encode() + b'#' + self.key.encode() + b'\x00'
        return [bytes(kv.key) for kv in self.db.get_range_startswith(prefix)]

    def bucket_dir_keys(self):
        """FoundationDB keys of the key's bucket directory entry."""
        prefix = (b'\x01' + self.bucket_id.encode() + b'\x00\x01objects\x00\x01'
                  + self.key.encode() + b'\x00')
        return [bytes(kv.key) for kv in self.db.get_range_startswith(prefix)]


class D4NVersionedRestoreTest(VersionedRestoreBase):
    """Restore of dirty versions of a versioned bucket."""

    def test_dirty_versions_restored_and_written_back_in_order(self):
        """Three dirty versions v1, v2, v3 of an object in a versioned bucket survive a restart of
        RGW1 and are written back: the backend gets every version, with its own data and mtime, and
        v3, the latest, is its current version (versions are written back oldest first). The
        directory then has no version list or bucket listing entry for the object, its version
        HEADs and data blocks are clean, and both RGWs list and serve every version."""
        payloads = [u.random_bytes(cfg.OBJECT_SIZE) for _ in range(3)]
        versions = u.put_versions(self.c1, self.bucket, self.key, payloads)
        v3 = versions[-1][0]
        listed, _ = u.list_versions(self.c1, self.bucket, self.key)
        mtimes = {v['VersionId']: v['LastModified'] for v in listed}
        both = {self.address[self.rgw1.label], self.address[self.rgw2.label]}
        entries = self.entries()
        for vid, data in versions:
            for rgw in (self.rgw1, self.rgw2):
                u.assert_cached(self, rgw, self.cache_dir[rgw.label], self.bucket_id, self.key, vid, data)
            heads = u.version_heads(entries, self.key, vid)
            self.assertTrue(heads and all(h.flag('dirty') for h in heads), f'{vid} HEADs: {heads}')
        self.assertEqual(self.backend_versions(), {}, 'versions in the backend before the restart')
        self.assertTrue(self.object_dir_keys(), 'no version list for the dirty versions')
        self.assertTrue(self.bucket_dir_keys(), 'no bucket listing entry for the dirty object')

        self.restart_rgw1_with_cleaning()
        self.assertTrue(
            u.wait_until(lambda: len(self.backend_versions()) == 3
                         and all(self.clean_on_rgw1(vid) for vid, _ in versions),
                         timeout=cfg.CLEANING_TIMEOUT, interval=1),
            f'timed out after {cfg.CLEANING_TIMEOUT}s waiting for RGW1 to write back '
            f'{[vid for vid, _ in versions]}: backend has {list(self.backend_versions())}')

        backend = self.backend_versions()
        self.assertEqual(set(backend), {vid for vid, _ in versions}, backend)
        current = [vid for vid, e in backend.items() if e['flags'] & 0x2]
        self.assertEqual(current, [v3], f'current version in the backend: {backend}')
        for vid, data in versions:
            with self.subTest(version=vid):
                meta = backend[vid]['meta']
                self.assertEqual(meta['size'], len(data), meta)
                self.assertEqual(meta['etag'], u.md5_hex(data), meta)
                with self.subTest(check='mtime kept'):
                    backend_mtime = datetime.datetime.fromisoformat(meta['mtime'].replace('Z', '+00:00'))
                    self.assertLess(abs((backend_mtime - mtimes[vid]).total_seconds()), 1,
                                    f'backend mtime {meta["mtime"]}, S3 LastModified {mtimes[vid]}')

        entries = self.entries()
        for vid, data in versions:
            with self.subTest(version=vid):
                heads = u.version_heads(entries, self.key, vid)
                self.assertTrue(heads, f'no version HEAD for {vid}')
                for head in heads:
                    self.assertFalse(head.flag('dirty'), head)
                    self.assertFalse(head.flag('invalid'), head)
                blocks = u.data_block_entries(entries, self.key, vid)
                self.assertEqual(sum(int(b.get('size')) for b in blocks), len(data), blocks)
                for block in blocks:
                    self.assertFalse(block.flag('dirty'), block)
                    self.assertTrue(both <= block.hosts, f'data block holders: {block}')
        self.assertEqual(self.object_dir_keys(), [], 'version list left after write-back')
        self.assertEqual(self.bucket_dir_keys(), [], 'bucket listing entry left after write-back')

        for rgw, client in ((self.rgw1, self.c1), (self.rgw2, self.c2)):
            with self.subTest(on=rgw.label):
                listed, markers = u.list_versions(client, self.bucket, self.key)
                self.assertEqual([v['VersionId'] for v in listed], [vid for vid, _ in reversed(versions)],
                                 f'{rgw}: ListObjectVersions')
                self.assertEqual([v['VersionId'] for v in listed if v['IsLatest']], [v3], listed)
                self.assertEqual(markers, [], f'{rgw}: delete markers')
                body, resp = u.get_object(client, self.bucket, self.key)
                self.assertEqual(resp.get('VersionId'), v3, f'{rgw}: simple GET')
                self.assertEqual(u.md5_hex(body), u.md5_hex(versions[-1][1]), f'{rgw}: simple GET')
                for vid, data in versions:
                    body, resp = u.get_object(client, self.bucket, self.key, VersionId=vid)
                    self.assertEqual(u.md5_hex(body), u.md5_hex(data), f'{rgw}: GET {vid}')

    def test_dirty_delete_marker_restored_and_written_back(self):
        """v1 and then a delete marker DM (simple DELETE), both dirty, survive a restart of RGW1 and
        are written back oldest first: the backend gets v1 and a delete marker with DM's version id,
        and the delete marker is its current version, so the object stays deleted. Both RGWs then
        return NoSuchKey for a simple GET and v1 for a GET by version id, and list DM as latest."""
        d1 = u.random_bytes(cfg.OBJECT_SIZE)
        (v1, _), = u.put_versions(self.c1, self.bucket, self.key, [d1])
        resp = self.c1.delete_object(Bucket=self.bucket, Key=self.key)
        self.assertTrue(resp.get('DeleteMarker'), resp)
        dm = resp['VersionId']
        _, markers = u.list_versions(self.c1, self.bucket, self.key)
        dm_mtime = next(m['LastModified'] for m in markers if m['VersionId'] == dm)
        for rgw in (self.rgw1, self.rgw2):
            path = u.cached_head_path(self.cache_dir[rgw.label], self.bucket_id, self.key, dm)
            self.assertTrue(u.wait_until(lambda: os.path.isfile(path)), f'{rgw}: no delete marker HEAD {path}')
            xattrs = u.cached_xattrs(path)
            self.assertEqual(xattrs.get('user.rgw.dirty'), '1', f'{rgw}: {path} xattrs {xattrs}')
            self.assertEqual(xattrs.get('user.rgw.deleteMarker'), '1', f'{rgw}: {path} xattrs {xattrs}')
        self.assertEqual(self.backend_versions(), {}, 'versions in the backend before the restart')

        self.restart_rgw1_with_cleaning()
        self.assertTrue(
            u.wait_until(lambda: set(self.backend_versions()) == {v1, dm} and self.clean_on_rgw1(v1),
                         timeout=cfg.CLEANING_TIMEOUT, interval=1),
            f'timed out after {cfg.CLEANING_TIMEOUT}s waiting for RGW1 to write back {v1} and {dm}: '
            f'backend has {self.backend_versions()}')

        backend = self.backend_versions()
        self.assertTrue(backend[dm]['flags'] & 0x4, f'{dm} is not a delete marker in the backend: {backend[dm]}')
        self.assertFalse(backend[v1]['flags'] & 0x4, backend[v1])
        current = [vid for vid, e in backend.items() if e['flags'] & 0x2]
        self.assertEqual(current, [dm], f'current version in the backend: {backend}')
        self.assertEqual(backend[v1]['meta']['etag'], u.md5_hex(d1), backend[v1])
        print(f'\n  delete marker mtime: S3 before restart {dm_mtime}, backend {backend[dm]["meta"]["mtime"]}')

        dm_path = u.cached_head_path(self.cache_dir[self.rgw1.label], self.bucket_id, self.key, dm)
        if os.path.isfile(dm_path):
            xattrs = u.cached_xattrs(dm_path)
            self.assertNotEqual(xattrs.get('user.rgw.dirty'), '1', f'{self.rgw1}: {dm_path} xattrs {xattrs}')
        entries = self.entries()
        for vid in (v1, dm):
            with self.subTest(version=vid):
                heads = u.version_heads(entries, self.key, vid)
                self.assertTrue(heads, f'no version HEAD for {vid}')
                for head in heads:
                    self.assertFalse(head.flag('dirty'), head)
                    self.assertFalse(head.flag('invalid'), head)
        self.assertEqual(self.object_dir_keys(), [], 'version list left after write-back')
        self.assertEqual(self.bucket_dir_keys(), [], 'bucket listing entry left after write-back')

        for rgw, client in ((self.rgw1, self.c1), (self.rgw2, self.c2)):
            with self.subTest(on=rgw.label):
                u.assert_no_such_key(self, client, self.bucket, self.key)
                body, _ = u.get_object(client, self.bucket, self.key, VersionId=v1)
                self.assertEqual(u.md5_hex(body), u.md5_hex(d1), f'{rgw}: GET {v1}')
                listed, markers = u.list_versions(client, self.bucket, self.key)
                self.assertEqual([v['VersionId'] for v in listed], [v1], f'{rgw}: versions')
                self.assertEqual([(m['VersionId'], m['IsLatest']) for m in markers], [(dm, True)],
                                 f'{rgw}: delete markers')

    def removed_delete_marker(self, strip_invalid_mark):
        """v1 and then a delete marker DM, both dirty; DM deleted by its version id, which tombstones
        its HEADs and marks its cached HEAD invalid. The crash in do_delete() after its directory
        commit and before the file is removed is simulated by clearing DM's tombstoned HEADs, and,
        with strip_invalid_mark, the invalid mark too. Returns (v1, d1, DM, DM's HEAD path on RGW1)."""
        d1 = u.random_bytes(cfg.OBJECT_SIZE)
        (v1, _), = u.put_versions(self.c1, self.bucket, self.key, [d1])
        dm = self.c1.delete_object(Bucket=self.bucket, Key=self.key)['VersionId']
        path = u.cached_head_path(self.cache_dir[self.rgw1.label], self.bucket_id, self.key, dm)
        self.assertTrue(u.wait_until(lambda: os.path.isfile(path)), f'{self.rgw1}: no delete marker HEAD {path}')
        resp = self.c1.delete_object(Bucket=self.bucket, Key=self.key, VersionId=dm)
        self.assertTrue(resp.get('DeleteMarker'), resp)
        xattrs = u.cached_xattrs(path)
        self.assertEqual(xattrs.get('user.rgw.invalid'), '1', f'{self.rgw1}: {path} xattrs {xattrs}')
        self.assertEqual(xattrs.get('user.rgw.deleteMarker'), '1', f'{self.rgw1}: {path} xattrs {xattrs}')
        heads = u.version_heads(self.entries(), self.key, dm)
        self.assertTrue(heads, f'no HEAD of the deleted delete marker {dm}')
        for head in heads:
            self.assertTrue(head.flag('invalid'), f'HEAD of the deleted delete marker: {head}')
            self.db.clear(head.key.encode())
        if strip_invalid_mark:
            os.removexattr(path, 'user.rgw.invalid')
        return v1, d1, dm, path

    def assert_delete_marker_removed(self, v1, d1, dm, path):
        """RGW1 removed DM's cached HEAD and wrote back only v1: the backend has v1 as its current
        version and no delete marker, and both RGWs serve and list v1."""
        self.assertTrue(
            u.wait_until(lambda: not os.path.isfile(path) and v1 in self.backend_versions()
                         and self.clean_on_rgw1(v1), timeout=cfg.CLEANING_TIMEOUT, interval=1),
            f'timed out after {cfg.CLEANING_TIMEOUT}s waiting for RGW1 to remove {dm} ({path} left: '
            f'{os.path.isfile(path)}) and write back {v1}: backend has {self.backend_versions()}')
        backend = self.backend_versions()
        self.assertEqual(set(backend), {v1}, f'backend versions: {backend}')
        self.assertTrue(backend[v1]['flags'] & 0x2, f'{v1} is not current: {backend}')
        self.assertEqual(backend[v1]['meta']['etag'], u.md5_hex(d1), backend[v1])
        self.assertEqual(u.version_heads(self.entries(), self.key, dm), [], f'HEAD of removed {dm}')
        for rgw, client in ((self.rgw1, self.c1), (self.rgw2, self.c2)):
            with self.subTest(on=rgw.label):
                body, resp = u.get_object(client, self.bucket, self.key)
                self.assertEqual(resp.get('VersionId'), v1, f'{rgw}: simple GET')
                self.assertEqual(u.md5_hex(body), u.md5_hex(d1), f'{rgw}: simple GET')
                listed, markers = u.list_versions(client, self.bucket, self.key)
                self.assertEqual([v['VersionId'] for v in listed], [v1], f'{rgw}: versions')
                self.assertEqual(markers, [], f'{rgw}: delete markers')

    def test_deleted_delete_marker_restored_invalid(self):
        """A dirty delete marker deleted by its version id, with a crash in do_delete() after its
        directory commit: its cached HEAD, marked invalid and with no HEAD left in the directory, is
        restored INVALID from its own attributes (the invalid marker path) and removed, never written
        back; v1 is written back as the current version."""
        self.restart_rgw1_with_cleaning_after(*self.removed_delete_marker(strip_invalid_mark=False))

    def test_deleted_delete_marker_without_invalid_mark(self):
        """As test_deleted_delete_marker_restored_invalid, with the invalid mark missing from the cached
        HEAD too: with no HEAD in the directory it is restored INVALID (the no-HEAD path) and removed."""
        self.restart_rgw1_with_cleaning_after(*self.removed_delete_marker(strip_invalid_mark=True))

    def restart_rgw1_with_cleaning_after(self, v1, d1, dm, path):
        self.restart_rgw1_with_cleaning()
        self.assert_delete_marker_removed(v1, d1, dm, path)


class D4NSuspendedRestoreTest(VersionedRestoreBase):
    """Restore of dirty "null" versions of a versioning-suspended bucket. The bucket was versioned
    and is suspended again at the start of each test; a PUT or a simple DELETE writes the "null"
    version, whose D4N version is named by the "_:null_<name>" HEAD."""

    BUCKET_PREFIX = 'd4n-restore-susp'

    def setUp(self):
        super().setUp()
        self.set_versioning('Suspended')

    def set_versioning(self, status):
        self.c1.put_bucket_versioning(Bucket=self.bucket, VersioningConfiguration={'Status': status})

    def null_head(self):
        """The "_:null_<name>" HEAD, or None."""
        want = f'{u.url_encode(self.bucket_id)}#{u.url_encode("_:null_" + self.key)}/block/0/0'
        return next((e for e in self.entries() if e.key == want), None)

    def null_version(self):
        """The D4N version of the "null" version: the "_:null_<name>" HEAD's version."""
        head = self.null_head()
        self.assertIsNotNone(head, f'no "_:null_" HEAD for {self.key}')
        self.assertTrue(head.get('version'), head)
        return head.get('version')

    def assert_dirty_on_both(self, version, data):
        for rgw in (self.rgw1, self.rgw2):
            u.assert_cached(self, rgw, self.cache_dir[rgw.label], self.bucket_id, self.key, version, data)
            xattrs = [u.cached_xattrs(path) for _, _, path in self.blocks_on(rgw, version)]
            self.assertTrue(all(x.get('user.rgw.dirty') == '1' for x in xattrs), f'{rgw}: {xattrs}')

    def wait_for(self, predicate, what):
        self.assertTrue(u.wait_until(predicate, timeout=cfg.CLEANING_TIMEOUT, interval=1),
                        f'timed out after {cfg.CLEANING_TIMEOUT}s waiting for {what}: backend has '
                        f'{ {vid: e["flags"] for vid, e in self.backend_versions().items()} }')

    def assert_heads_clean(self, version):
        heads = u.version_heads(self.entries(), self.key, version)
        self.assertTrue(heads, f'no version HEAD for {self.key} {version}')
        for head in heads:
            self.assertFalse(head.flag('dirty'), head)
            self.assertFalse(head.flag('invalid'), head)

    def assert_null_on_both(self, data):
        """Both RGWs serve data for a simple GET and a GET of VersionId=null, and list it as the
        latest "null" version."""
        for rgw, client in ((self.rgw1, self.c1), (self.rgw2, self.c2)):
            with self.subTest(on=rgw.label):
                for kwargs in ({}, {'VersionId': 'null'}):
                    body, _ = u.get_object(client, self.bucket, self.key, **kwargs)
                    self.assertEqual(u.md5_hex(body), u.md5_hex(data), f'{rgw}: GET {kwargs}')
                listed, markers = u.list_versions(client, self.bucket, self.key)
                self.assertEqual([(v['VersionId'], v['IsLatest']) for v in listed], [('null', True)],
                                 f'{rgw}: versions')
                self.assertEqual(markers, [], f'{rgw}: delete markers')

    def test_dirty_null_version_restored_and_written_back(self):
        """A dirty "null" version survives a restart of RGW1 and is written back: the backend gets
        it as its "null" version (current), with its data; its HEADs and data blocks are clean;
        the directory has no version list or bucket listing entry for it; both RGWs serve it."""
        data = u.random_bytes(cfg.OBJECT_SIZE)
        self.c1.put_object(Bucket=self.bucket, Key=self.key, Body=data)
        version = self.null_version()
        self.assert_dirty_on_both(version, data)
        print(f'\n  data block xattrs: {u.cached_xattrs(self.blocks_on(self.rgw1, version)[0][2])}')
        self.assertEqual(self.backend_versions(), {}, 'versions in the backend before the restart')

        self.restart_rgw1_with_cleaning()
        self.wait_for(lambda: 'null' in self.backend_versions() and self.clean_on_rgw1(version),
                      f'RGW1 to write back {version}')

        backend = self.backend_versions()
        self.assertEqual(set(backend), {'null'}, backend)
        # A plain entry (flags 0, no OLH) is how the backend keeps a null version nothing else is versioned over.
        self.assertTrue(backend['null']['flags'] in (0, 0x3), f'null is not current: {backend}')
        self.assertEqual(backend['null']['meta']['size'], len(data), backend)
        self.assertEqual(backend['null']['meta']['etag'], u.md5_hex(data), backend)
        self.assert_heads_clean(version)
        for block in u.data_block_entries(self.entries(), self.key, version):
            self.assertFalse(block.flag('dirty'), block)
        print(f'  plain-name HEAD after write-back: '
              f'{u.plain_head(self.entries(), self.bucket_id, self.key)}')
        with self.subTest(check='directory'):
            self.assertEqual(self.object_dir_keys(), [], 'version list left after write-back')
            self.assertEqual(self.bucket_dir_keys(), [], 'bucket listing entry left after write-back')
        self.assert_null_on_both(data)

    def test_dirty_null_delete_marker_restored_and_written_back(self):
        """A dirty "null" version and then a dirty "null" delete marker over it (a simple DELETE)
        survive a restart of RGW1: the replaced version is never written back, and the backend gets
        a "null" delete marker as its current version, so the object stays deleted."""
        data = u.random_bytes(cfg.OBJECT_SIZE)
        self.c1.put_object(Bucket=self.bucket, Key=self.key, Body=data)
        version = self.null_version()
        resp = self.c1.delete_object(Bucket=self.bucket, Key=self.key)
        self.assertTrue(resp.get('DeleteMarker'), resp)
        self.assertEqual(resp.get('VersionId'), 'null', resp)
        dm = self.null_version()
        self.assertNotEqual(dm, version)
        self.assertTrue(self.null_head().flag('deleteMarker'), self.null_head())
        for rgw in (self.rgw1, self.rgw2):
            path = u.cached_head_path(self.cache_dir[rgw.label], self.bucket_id, self.key, dm)
            self.assertTrue(u.wait_until(lambda: os.path.isfile(path)), f'{rgw}: no delete marker HEAD {path}')
            xattrs = u.cached_xattrs(path)
            print(f'\n  {rgw.label} delete marker HEAD xattrs: {xattrs}')
            self.assertEqual(xattrs.get('user.rgw.dirty'), '1', f'{rgw}: {path} xattrs {xattrs}')
        self.assertEqual(self.backend_versions(), {}, 'versions in the backend before the restart')

        self.restart_rgw1_with_cleaning()
        self.wait_for(lambda: any(e['flags'] & 0x4 for e in self.backend_versions().values())
                      and not self.blocks_on(self.rgw1, version),
                      f'RGW1 to write back the delete marker {dm} and remove {version}')

        backend = self.backend_versions()
        self.assertEqual(set(backend), {'null'}, f'backend versions: {backend}')
        self.assertTrue(backend['null']['flags'] & 0x4, f'null is not a delete marker: {backend}')
        self.assertTrue(backend['null']['flags'] & 0x2, f'null is not current: {backend}')
        for rgw, client in ((self.rgw1, self.c1), (self.rgw2, self.c2)):
            with self.subTest(on=rgw.label):
                u.assert_no_such_key(self, client, self.bucket, self.key)
                listed, markers = u.list_versions(client, self.bucket, self.key)
                self.assertEqual(listed, [], f'{rgw}: versions')
                self.assertEqual([(m['VersionId'], m['IsLatest']) for m in markers], [('null', True)],
                                 f'{rgw}: delete markers')

    def test_dirty_null_version_keeps_its_metadata_after_versioning_enabled(self):
        """A dirty "null" version, then versioning enabled again and a dirty version v2 with other
        metadata: after a restart of RGW1 both are written back, the "null" version with its own
        Content-Type (not v2's) and data, and v2 is the backend's current version."""
        d_null, d2 = u.random_bytes(cfg.OBJECT_SIZE), u.random_bytes(cfg.OBJECT_SIZE)
        self.c1.put_object(Bucket=self.bucket, Key=self.key, Body=d_null, ContentType='text/plain',
                           Metadata={'gen': 'null'})
        v_null = self.null_version()
        self.addCleanup(self.set_versioning, 'Suspended')
        self.set_versioning('Enabled')
        resp = self.c1.put_object(Bucket=self.bucket, Key=self.key, Body=d2, ContentType='image/png',
                                  Metadata={'gen': 'v2'})
        v2 = resp['VersionId']
        self.assertNotEqual(v2, 'null')
        self.assert_dirty_on_both(v_null, d_null)
        self.assert_dirty_on_both(v2, d2)
        self.assertEqual(self.backend_versions(), {}, 'versions in the backend before the restart')

        self.restart_rgw1_with_cleaning()
        self.wait_for(lambda: len(self.backend_versions()) >= 2
                      and self.clean_on_rgw1(v_null) and self.clean_on_rgw1(v2),
                      f'RGW1 to write back {v_null} and {v2}')

        backend = self.backend_versions()
        self.assertEqual(set(backend), {'null', v2}, f'backend versions: {backend}')
        current = [vid for vid, e in backend.items() if e['flags'] & 0x2]
        self.assertEqual(current, [v2], f'current version in the backend: {backend}')
        for vid, data, ctype in (('null', d_null, 'text/plain'), (v2, d2, 'image/png')):
            with self.subTest(version=vid):
                meta = backend[vid]['meta']
                self.assertEqual(meta['etag'], u.md5_hex(data), meta)
                self.assertEqual(meta['content_type'], ctype, meta)
        for rgw, client in ((self.rgw1, self.c1), (self.rgw2, self.c2)):
            with self.subTest(on=rgw.label):
                body, resp = u.get_object(client, self.bucket, self.key, VersionId='null')
                self.assertEqual(u.md5_hex(body), u.md5_hex(d_null), f'{rgw}: GET null')
                self.assertEqual(resp['ContentType'], 'text/plain', f'{rgw}: GET null')
                self.assertEqual(resp['Metadata'], {'gen': 'null'}, f'{rgw}: GET null')

    def test_overwritten_dirty_null_version_removed(self):
        """A dirty "null" version (two blocks) overwritten by a smaller "null" PUT (one block) while
        dirty: after a restart of RGW1 the replaced version is removed from RGW1 (all of its blocks)
        and never written back; the new one is written back as the backend's "null" version."""
        d1, d2 = u.random_bytes(cfg.OBJECT_SIZE), u.random_bytes(cfg.BLOCK_SIZE // 4)
        self.c1.put_object(Bucket=self.bucket, Key=self.key, Body=d1)
        v1 = self.null_version()
        self.c1.put_object(Bucket=self.bucket, Key=self.key, Body=d2)
        v2 = self.null_version()
        self.assertNotEqual(v1, v2)
        self.assert_dirty_on_both(v2, d2)
        old = self.blocks_on(self.rgw1, v1)
        self.assertEqual(len(old), 2, f'{self.rgw1}: blocks of {v1}: {old}')
        print(f'\n  replaced version xattrs on RGW1: {[u.cached_xattrs(p) for _, _, p in old]}')
        self.assertEqual(self.backend_versions(), {}, 'versions in the backend before the restart')

        self.restart_rgw1_with_cleaning()
        self.wait_for(lambda: not self.blocks_on(self.rgw1, v1) and self.clean_on_rgw1(v2),
                      f'RGW1 to remove {v1} ({self.blocks_on(self.rgw1, v1)} left) and write back {v2}')

        backend = self.backend_versions()
        self.assertEqual(set(backend), {'null'}, backend)
        self.assertEqual(backend['null']['meta']['size'], len(d2), backend)
        self.assertEqual(backend['null']['meta']['etag'], u.md5_hex(d2), backend)
        self.assertEqual(u.version_heads(self.entries(), self.key, v1), [], f'version HEAD of removed {v1}')
        self.assert_heads_clean(v2)
        self.assert_null_on_both(d2)

    def strip_invalid_mark(self, version):
        """Takes the invalid mark off version's blocks on RGW1, as after a crash between the directory
        commit that replaced version and the update of its files; checks first that it was set and
        that version's own HEAD is tombstoned in the directory."""
        heads = u.version_heads(self.entries(), self.key, version)
        self.assertTrue(heads, f'no version HEAD for replaced {version}')
        for head in heads:
            self.assertTrue(head.flag('invalid'), f'replaced {version} HEAD not tombstoned: {head}')
        files = self.blocks_on(self.rgw1, version)
        self.assertTrue(files, f'{self.rgw1}: no blocks of replaced {version}')
        for _, _, path in files:
            xattrs = u.cached_xattrs(path)
            self.assertEqual(xattrs.get('user.rgw.invalid'), '1', f'{self.rgw1}: {path} xattrs {xattrs}')
            os.removexattr(path, 'user.rgw.invalid')

    def test_overwritten_dirty_null_version_without_invalid_mark(self):
        """As test_overwritten_dirty_null_version_removed, with the invalid mark then taken off the
        replaced version's blocks on RGW1: it is still restored INVALID, from its tombstoned
        "_:<version>_<name>" HEAD, removed and never written back; the new one is written back."""
        d1, d2 = u.random_bytes(cfg.OBJECT_SIZE), u.random_bytes(cfg.BLOCK_SIZE // 4)
        self.c1.put_object(Bucket=self.bucket, Key=self.key, Body=d1)
        v1 = self.null_version()
        self.c1.put_object(Bucket=self.bucket, Key=self.key, Body=d2)
        v2 = self.null_version()
        self.assertNotEqual(v1, v2)
        self.assert_dirty_on_both(v2, d2)
        self.strip_invalid_mark(v1)

        self.restart_rgw1_with_cleaning()
        self.wait_for(lambda: not self.blocks_on(self.rgw1, v1) and self.clean_on_rgw1(v2),
                      f'RGW1 to remove {v1} ({self.blocks_on(self.rgw1, v1)} left) and write back {v2}')

        backend = self.backend_versions()
        self.assertEqual(set(backend), {'null'}, backend)
        self.assertEqual(backend['null']['meta']['size'], len(d2), backend)
        self.assertEqual(backend['null']['meta']['etag'], u.md5_hex(d2), backend)
        self.assertEqual(u.version_heads(self.entries(), self.key, v1), [], f'version HEAD of removed {v1}')
        self.assert_heads_clean(v2)
        self.assert_null_on_both(d2)

    def test_dirty_null_version_replaced_by_delete_marker_without_invalid_mark(self):
        """A dirty "null" version replaced by a dirty "null" delete marker, with the invalid mark then
        taken off the version's blocks on RGW1: it is restored INVALID from its tombstoned
        "_:<version>_<name>" HEAD and removed, never written back; the backend gets only the "null"
        delete marker."""
        data = u.random_bytes(cfg.OBJECT_SIZE)
        self.c1.put_object(Bucket=self.bucket, Key=self.key, Body=data)
        version = self.null_version()
        resp = self.c1.delete_object(Bucket=self.bucket, Key=self.key)
        self.assertTrue(resp.get('DeleteMarker'), resp)
        dm = self.null_version()
        self.assertNotEqual(dm, version)
        self.strip_invalid_mark(version)

        self.restart_rgw1_with_cleaning()
        self.wait_for(lambda: any(e['flags'] & 0x4 for e in self.backend_versions().values())
                      and not self.blocks_on(self.rgw1, version),
                      f'RGW1 to write back the delete marker {dm} and remove {version}')

        backend = self.backend_versions()
        self.assertEqual(set(backend), {'null'}, f'backend versions: {backend}')
        self.assertTrue(backend['null']['flags'] & 0x4, f'null is not a delete marker: {backend}')
        self.assertEqual(u.version_heads(self.entries(), self.key, version), [],
                         f'version HEAD of removed {version}')
        for rgw, client in ((self.rgw1, self.c1), (self.rgw2, self.c2)):
            with self.subTest(on=rgw.label):
                u.assert_no_such_key(self, client, self.bucket, self.key)


if __name__ == '__main__':
    unittest.main()
