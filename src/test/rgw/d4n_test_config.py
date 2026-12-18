"""
Configuration for the D4N distributed (two RGW) end-to-end tests.

The tests run against an already running setup: two RGWs with the D4N filter, sharing one
FoundationDB directory, on top of a RADOS cluster (e.g. vstart). Nothing is started here.

Endpoints, admin sockets and paths come from environment variables with defaults that match a
vstart build directory. Per-RGW D4N settings (cache directory, local address, write cache,
remote put, cleaning interval) are read from each running RGW through its admin socket, so the
tests always use the values the RGW actually runs with.

Environment variables:
  D4N_BUILD_DIR             build directory with bin/ and out/ (default: current directory)
  D4N_CEPH_CONF             ceph.conf used by radosgw-admin (default: $D4N_BUILD_DIR/ceph.conf)
  D4N_RGW1_PORT             port of RGW1 (default: 8000)
  D4N_RGW2_PORT             port of RGW2 (default: 8001)
  D4N_RGW1_ASOK             admin socket of RGW1 (default: $D4N_BUILD_DIR/out/radosgw.<port>.asok)
  D4N_RGW2_ASOK             admin socket of RGW2 (default: $D4N_BUILD_DIR/out/radosgw.<port>.asok)
  D4N_FDB_CLUSTER_FILE      FoundationDB cluster file (default: FoundationDB's default)
  D4N_ACCESS_KEY            S3 access key (default: test3)
  D4N_SECRET_KEY            S3 secret key (default: test3)
  D4N_MIN_CLEANING_INTERVAL minimum rgw_d4n_cache_cleaning_interval in seconds required so that
                            no version is written back during a test (default: 1800)
  D4N_CHECK_CACHE_HITS      if "1", also check RGW2's d4n_cache_hits perf counter on GETs
  D4N_RGW1_PID              pid file of RGW1 (default: $D4N_BUILD_DIR/out/radosgw.<port>.pid)
  D4N_RGW2_PID              pid file of RGW2 (default: $D4N_BUILD_DIR/out/radosgw.<port>.pid)
  D4N_RESTART_TIMEOUT       seconds to wait for an RGW to stop, and to come back up (default: 120)
  D4N_RESTORE_CLEANING_INTERVAL
                            rgw_d4n_cache_cleaning_interval, in seconds, that the restore tests
                            restart RGW1 with to have its restored dirty objects cleaned (default: 2)
  D4N_CLEANING_TIMEOUT      seconds to wait for that cleaning to finish (default: 90)

The S3 user is a manual prerequisite (run once from the build directory):
  ./bin/radosgw-admin -c ceph.conf user create --uid=test3 --display-name=test3 \\
      --access-key=test3 --secret-key=test3
  ./bin/radosgw-admin -c ceph.conf caps add --uid=test3 --caps="buckets=*"

The buckets cap is what lets the tests remove a non-empty bucket without radosgw-admin:
remove_bucket_with_objects() sends DELETE /admin/bucket?purge-objects=true, and
RGWOp_Bucket_Remove::check_caps() requires "buckets" write access. Running the removal
inside the RGW is deliberate - that is where the D4N cache policy lives.
"""

import json
import os
import signal
import subprocess
import time
import urllib.error
import urllib.request

BUILD_DIR = os.environ.get('D4N_BUILD_DIR', os.getcwd())
CEPH_CONF = os.environ.get('D4N_CEPH_CONF', os.path.join(BUILD_DIR, 'ceph.conf'))
CEPH_BIN = os.path.join(BUILD_DIR, 'bin', 'ceph')
RADOSGW_ADMIN_BIN = os.path.join(BUILD_DIR, 'bin', 'radosgw-admin')

ACCESS_KEY = os.environ.get('D4N_ACCESS_KEY', 'test3')
SECRET_KEY = os.environ.get('D4N_SECRET_KEY', 'test3')
# Region used to sign admin REST API requests. RGW verifies the signature against the region
# in the credential scope, so any consistent value works for a single-zone setup.
ADMIN_REGION = os.environ.get('D4N_ADMIN_REGION', 'us-east-1')

FDB_CLUSTER_FILE = os.environ.get('D4N_FDB_CLUSTER_FILE') or None
FDB_API_VERSION = 730

MIN_CLEANING_INTERVAL = int(os.environ.get('D4N_MIN_CLEANING_INTERVAL', '1800'))
EXPECTED_CLEANING_INTERVAL = MIN_CLEANING_INTERVAL  # Alias for compatibility
CHECK_CACHE_HITS = os.environ.get('D4N_CHECK_CACHE_HITS', '0') == '1'

# Object size used by the tests: larger than one 4 MiB block, so data spans more than one block.
OBJECT_SIZE = 7 * 1024 * 1024
BLOCK_SIZE = 4 * 1024 * 1024

# How long to wait for something that should already be true when a request returns
# (e.g. the replica written by a synchronous remote put).
SETTLE_TIMEOUT = float(os.environ.get('D4N_SETTLE_TIMEOUT', '5'))

# How long to wait for cleanup operations after bucket removal
# Default is 2x the cleaning interval to allow for:
# - One cycle for remote RGWs to detect tombstones and clean their caches
# - One cycle for background cleaning to remove FDB tombstones
# Can be overridden with D4N_CLEANUP_TIMEOUT environment variable
default_cleanup_timeout = str(MIN_CLEANING_INTERVAL * 2)
CLEANUP_TIMEOUT = float(os.environ.get('D4N_CLEANUP_TIMEOUT', default_cleanup_timeout))
RESTART_TIMEOUT = float(os.environ.get('D4N_RESTART_TIMEOUT', '120'))
RESTORE_CLEANING_INTERVAL = int(os.environ.get('D4N_RESTORE_CLEANING_INTERVAL', '2'))


def _wait_for(predicate, timeout, what, interval=0.5):
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() >= deadline:
            raise RuntimeError(f'timed out after {timeout}s waiting for {what}')
        time.sleep(interval)


def _alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


class RGWInstance:
    """One running RGW: its S3 endpoint, its admin socket and its pid file."""

    def __init__(self, label, port, asok, pid_file):
        self.label = label
        self.port = port
        self.endpoint = f'http://127.0.0.1:{port}'
        self.asok = asok
        self.pid_file = pid_file
        # Command line, environment and working directory the RGW was first started with, recorded
        # on the first restart(); and the arguments restart() last added to that command line.
        self._launch = None
        self.extra_args = []

    def _admin_socket(self, *args):
        # stderr is kept out of the JSON: a vstart build's bin/ceph prints a
        # "DEVELOPER MODE" banner there.
        proc = subprocess.run([CEPH_BIN, '--admin-daemon', self.asok, *args],
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False)
        if proc.returncode != 0:
            raise RuntimeError(f'{" ".join(args)} failed ({proc.returncode}): '
                               f'{proc.stderr.decode(errors="replace").strip()}')
        return json.loads(proc.stdout)

    def config_get(self, option):
        """Value of a config option in the running RGW, as a string."""
        return str(self._admin_socket('config', 'get', option)[option])

    def config_set(self, option, value):
        """Sets a config option in the running RGW (only options that are read at runtime take
        effect without a restart)."""
        self._admin_socket('config', 'set', option, str(value))

    def perf_counter(self, name):
        """Sum of a perf counter over all sections of the RGW's perf dump (0 if absent)."""
        dump = self._admin_socket('perf', 'dump')
        total = 0
        for section in dump.values():
            if isinstance(section, dict) and name in section:
                value = section[name]
                total += value if isinstance(value, int) else int(value.get('avgcount', 0))
        return total

    def pid(self):
        """Pid in the RGW's pid file, or None (no pid file, or the RGW is between restarts)."""
        try:
            with open(self.pid_file) as f:
                return int(f.read().strip())
        except (OSError, ValueError):
            return None

    def _ready(self):
        """Whether the RGW answers on its admin socket and on its S3 port."""
        try:
            self._admin_socket('version')
        except Exception:
            return False
        try:
            urllib.request.urlopen(self.endpoint, timeout=2).close()
        except urllib.error.HTTPError:
            pass  # any HTTP answer (e.g. 403 for an anonymous request) means the frontend is up
        except OSError:
            return False
        return True

    def restart(self, extra_args=(), kill_signal=signal.SIGTERM, timeout=RESTART_TIMEOUT):
        """Stops the RGW (kill_signal: SIGTERM for a clean stop, SIGKILL for a crash) and starts it
        again with the command line, environment and working directory it was first started with,
        plus extra_args (e.g. ['--rgw_d4n_cache_cleaning_interval=2']: command line options override
        ceph.conf). A restart without extra_args brings the RGW back to its original configuration.
        Returns once the new RGW answers on its admin socket and its S3 port; on its way up the RGW
        restores its cache from disk (LFUDAPolicy::init())."""
        old_pid = self.pid()
        if old_pid is None or not _alive(old_pid):
            raise RuntimeError(f'{self}: no running RGW in pid file {self.pid_file}')
        if self._launch is None:
            proc = f'/proc/{old_pid}'
            with open(f'{proc}/cmdline', 'rb') as f:
                cmdline = [a.decode() for a in f.read().split(b'\0') if a]
            with open(f'{proc}/environ', 'rb') as f:
                env = dict(e.decode(errors='replace').split('=', 1)
                           for e in f.read().split(b'\0') if b'=' in e)
            self._launch = (cmdline, env, os.readlink(f'{proc}/cwd'))
        cmdline, env, cwd = self._launch

        os.kill(old_pid, kill_signal)
        try:
            _wait_for(lambda: not _alive(old_pid), timeout, f'{self} (pid {old_pid}) to exit')
        except RuntimeError:
            if kill_signal == signal.SIGKILL:
                raise
            os.kill(old_pid, signal.SIGKILL)
            _wait_for(lambda: not _alive(old_pid), timeout, f'{self} (pid {old_pid}) to exit')

        # Started in its own session, so that it works whether radosgw daemonizes (vstart) or not.
        subprocess.Popen(cmdline + list(extra_args), cwd=cwd, env=env, stdin=subprocess.DEVNULL,
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                         start_new_session=True)
        self.extra_args = list(extra_args)
        _wait_for(lambda: self.pid() not in (None, old_pid) and _alive(self.pid()), timeout,
                  f'{self} to write a new pid to {self.pid_file}')
        _wait_for(self._ready, timeout, f'{self} to answer on {self.asok} and {self.endpoint}')

    def __repr__(self):
        return f'{self.label}({self.endpoint})'


def _rgw(label, port_var, default_port, asok_var, pid_var):
    port = int(os.environ.get(port_var, default_port))
    asok = os.environ.get(asok_var, os.path.join(BUILD_DIR, 'out', f'radosgw.{port}.asok'))
    pid_file = os.environ.get(pid_var, os.path.join(BUILD_DIR, 'out', f'radosgw.{port}.pid'))
    return RGWInstance(label, port, asok, pid_file)


RGW1 = _rgw('RGW1', 'D4N_RGW1_PORT', '8000', 'D4N_RGW1_ASOK', 'D4N_RGW1_PID')
RGW2 = _rgw('RGW2', 'D4N_RGW2_PORT', '8001', 'D4N_RGW2_ASOK', 'D4N_RGW2_PID')
