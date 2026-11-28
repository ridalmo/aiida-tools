"""`atools doctor`: read-only health check of an AiiDA profile whose processes look stuck.

It never changes anything: it prints what is wrong and the commands that fix it, in order.

Failure modes it recognises (all seen in production):
  * PostgreSQL / RabbitMQ not running (e.g. killed by a reboot: they are not system services), stale daemon PID file
  * disk/quota full                -> PostgreSQL PANIC and crash-restart
  * PostgreSQL restarted under a running daemon -> every worker keeps a dead DB session
                                      (PendingRollbackError), nothing advances anymore
  * active processes without a RabbitMQ task     -> zombies after the next daemon restart
  * a worker frozen on a half-open SSH connection -> RPC timeouts for all its processes
  * processes paused only inside the worker (DB says not paused, aiida-core #6569)
  * SSH key in OPENSSH format / expired SSH certificate -> paramiko cannot authenticate
"""
from __future__ import annotations

import concurrent.futures as cf
import datetime as dt
import glob
import os
import re
import shutil
import socket
import subprocess
import sys
import threading
import time
from collections import Counter, defaultdict

import click

ACTIVE = ['created', 'waiting', 'running']
TRANSIENT_CALC_STATES = {'uploading', 'submitting', 'retrieving', 'stashing', 'unstashing', 'parsing'}

# ----------------------------------------------------------------------------------------------------------------------
# output helpers

COLORS = {'OK': 'green', 'INFO': 'cyan', 'WARN': 'yellow', 'FAIL': 'red'}
FINDINGS: list[tuple[str, str]] = []
ACTIONS: dict[int, list[str]] = defaultdict(list)
_COLOR: bool | None = None  # None: colors only on a terminal
_DEBUG = False


def echo(text: str = '') -> None:
    click.echo(text, color=_COLOR)


def say(level: str, text: str) -> None:
    echo(f'{click.style(f"[{level:^4}]", fg=COLORS[level])} {text}')
    if level in ('WARN', 'FAIL'):
        FINDINGS.append((level, text))


def act(priority: int, *lines: str) -> None:
    """Queue suggested commands; lower priority number = do it first. Lines starting with 4 spaces are sub-steps."""
    for line in lines:
        if line not in ACTIONS[priority]:
            ACTIONS[priority].append(line)


def section(title: str) -> None:
    echo(f'\n=== {title} ' + '=' * max(0, 74 - len(title)))


def guarded(name: str, func, *args, default=None):
    """Run one check; if it crashes, report it and go on with the others."""
    try:
        return func(*args)
    except Exception as exc:
        if _DEBUG:
            raise
        say('FAIL', f'the {name} check crashed: {exc!r}'[:300] + ' (re-run with --debug for the traceback)')
        return default


def age(seconds: float) -> str:
    seconds = abs(seconds)
    if seconds < 120:
        return f'{seconds:.0f} s'
    if seconds < 7200:
        return f'{seconds / 60:.0f} min'
    if seconds < 172800:
        return f'{seconds / 3600:.1f} h'
    return f'{seconds / 86400:.1f} d'


def stamp(epoch: float | None) -> str:
    return '?' if epoch is None else dt.datetime.fromtimestamp(epoch).strftime('%Y-%m-%d %H:%M:%S')


def short_pks(pks, n: int = 40) -> str:
    pks = sorted(pks)
    text = ' '.join(map(str, pks[:n]))
    return text + (f' ... (+{len(pks) - n})' if len(pks) > n else '')


def run_cmd(cmd: list[str], timeout: float = 60, env: dict | None = None) -> str | None:
    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, env=env)
    except (FileNotFoundError, subprocess.TimeoutExpired, PermissionError):
        return None
    return res.stdout if res.returncode == 0 else None


def tail_lines(path: str, megabytes: float) -> list[str]:
    """Return the lines of the last ``megabytes`` of a (possibly huge) text file."""
    size = os.path.getsize(path)
    nbytes = int(megabytes * 2**20)
    with open(path, 'rb') as handle:
        if size > nbytes:
            handle.seek(size - nbytes)
            handle.readline()  # drop the partial first line
        return handle.read().decode('utf-8', errors='replace').splitlines()


# ----------------------------------------------------------------------------------------------------------------------
# 0. machine and services: shared helpers

TIMESTAMP = re.compile(r'(\d{4}-\d\d-\d\d)[ T](\d\d:\d\d:\d\d)')


def boot_epoch() -> float | None:
    try:
        import psutil

        return psutil.boot_time()
    except Exception:
        return None


def is_local(host: str) -> bool:
    return (not host or host.startswith('/') or host in ('localhost', '127.0.0.1', '::1')
            or host in (socket.gethostname(), socket.getfqdn()))


def tcp_probe(host: str, port: int, timeout: float = 3) -> str | None:
    """None if something accepts TCP connections on host:port, otherwise the reason."""
    try:
        with socket.create_connection((host or 'localhost', port), timeout=timeout):
            return None
    except OSError as exc:  # refused, timed out, unknown host
        return exc.strerror or str(exc) or type(exc).__name__


def line_epoch(line: str) -> float | None:
    m = TIMESTAMP.match(line)
    return time.mktime(time.strptime(f'{m.group(1)} {m.group(2)}', '%Y-%m-%d %H:%M:%S')) if m else None


def how_it_stopped(logfile: str, boot: float | None, clean: str, failed: str) -> tuple[str, str]:
    """(kind, sentence) on how a service that is not running ended, read from the tail of its log.

    kind is 'reboot', 'clean', 'failed', 'died' or 'unknown'.
    """
    stamped = [(t, line) for line in tail_lines(logfile, 0.25) if (t := line_epoch(line)) is not None]
    if not stamped:
        return 'unknown', f'no timestamped line in {logfile}'
    last_t, last_line = stamped[-1]
    recent = [line for _, line in stamped[-15:]]
    i_failed = max((i for i, line in enumerate(recent) if re.search(failed, line)), default=-1)
    i_clean = max((i for i, line in enumerate(recent) if re.search(clean, line)), default=-1)
    rebooted = boot is not None and last_t < boot
    if i_failed > i_clean:
        return 'failed', f'it FAILED ({recent[i_failed].strip()[:220]})'
    if i_clean >= 0:
        return 'clean', (f'it was stopped cleanly at {stamp(last_t)}'
                         + (f', before the reboot of {stamp(boot)}' if rebooted else ''))
    if rebooted:
        return 'reboot', (f'it was killed by the reboot of the machine at {stamp(boot)} (last log line '
                          f'{stamp(last_t)}, no shutdown message)')
    return 'died', f'it died without a shutdown message; last log line: {last_line.strip()[:200]}'


def conda_env_name() -> str | None:
    """Name of the conda environment of this interpreter (where pg_ctl and rabbitmq-server usually live)."""
    if not os.path.isdir(os.path.join(sys.prefix, 'conda-meta')):
        return None
    parent = os.path.basename(os.path.dirname(sys.prefix))
    return os.path.basename(sys.prefix) if parent == 'envs' else 'base'


def env_path() -> str:
    """PATH with the bin directory of this environment first (pg_ctl, rabbitmqctl, ...)."""
    return os.path.join(sys.prefix, 'bin') + os.pathsep + os.environ.get('PATH', '')


# ----------------------------------------------------------------------------------------------------------------------
# 1. PostgreSQL

PG_PATTERNS = {
    'disk full': r'No space left on device|could not extend file|Disk quota exceeded',
    'crash/restart': r'PANIC|was terminated by signal|all server processes terminated|automatic recovery in progress',
    'out of memory': r'out of memory|Cannot allocate memory',
    'connection limit': r'too many clients|remaining connection slots are reserved',
}
PG_CLEAN = r'database system is shut down'
PG_FAILED = (r'PANIC|No space left on device|Disk quota exceeded|terminated by signal|could not bind|could not create '
             r'(listen|lock|shared)|lock file .* already exists|invalid permissions|aborting startup')


def find_postmaster(port: int):
    """Return (process, data directory, log file or None) of the local postmaster listening on ``port``."""
    import psutil

    for proc in psutil.process_iter(['pid', 'cmdline']):
        cmd = proc.info['cmdline'] or []
        if not cmd or os.path.basename(cmd[0]) not in ('postgres', 'postmaster') or '-D' not in cmd:
            continue
        datadir = cmd[cmd.index('-D') + 1]
        try:
            datadir = proc.cwd()  # postgres chdirs into its data directory, so this also resolves a relative -D
        except psutil.Error:
            pass
        try:
            with open(os.path.join(datadir, 'postmaster.pid')) as handle:
                lines = handle.read().splitlines()
            if len(lines) > 3 and int(lines[3]) != port:
                continue
        except (OSError, ValueError):
            pass
        logfile = None
        try:  # `pg_ctl -l <file>` redirects stderr of the postmaster to the log file
            target = os.readlink(f'/proc/{proc.pid}/fd/2')
            if os.path.isfile(target):
                logfile = target
        except OSError:
            pass
        return proc, datadir, logfile
    return None, None, None


def pg_conf_port(datadir: str) -> int:
    port = 5432
    for name in ('postgresql.conf', 'postgresql.auto.conf'):  # the auto file wins, and so does the last setting
        try:
            with open(os.path.join(datadir, name)) as handle:
                text = handle.read()
        except OSError:
            continue
        for m in re.finditer(r'^\s*port\s*=\s*(\d+)', text, flags=re.MULTILINE):
            port = int(m.group(1))
    return port


def find_pg_datadir(port: int, explicit: str | None, repo: str | None) -> tuple[str | None, str]:
    """(data directory, how it was found) of the local cluster that should listen on ``port``, when it is down."""
    if explicit:
        return os.path.realpath(explicit), '--pg-data'
    if os.environ.get('PGDATA'):
        return os.path.realpath(os.environ['PGDATA']), '$PGDATA'
    roots = []
    if repo:  # e.g. <dir>/{repository/<profile>, pgdata}: the data directory next to the file repository
        path = os.path.realpath(repo)
        for _ in range(3):
            path = os.path.dirname(path)
            roots.append(path)
    roots += [os.path.expanduser('~'), os.path.expanduser('~/.aiida')]
    found = set()
    for root in roots:
        for marker in glob.glob(os.path.join(root, 'PG_VERSION')) + glob.glob(os.path.join(root, '*', 'PG_VERSION')):
            datadir = os.path.dirname(marker)
            if pg_conf_port(datadir) == port:
                found.add(os.path.realpath(datadir))
    if not found:
        return None, ''

    def last_checkpoint(datadir):
        try:
            return os.path.getmtime(os.path.join(datadir, 'global', 'pg_control'))
        except OSError:
            return 0

    best = max(found, key=last_checkpoint)
    return best, ('found next to the file repository / in ~' if len(found) == 1 else
                  f'most recently used of {len(found)} clusters for port {port}: {", ".join(sorted(found))}')


def pg_logfile(datadir: str, explicit: str | None, fd_log: str | None) -> str | None:
    if explicit:
        return explicit if os.path.isfile(explicit) else None
    candidates = ([fd_log, os.path.join(datadir, 'logfile')] + sorted(glob.glob(os.path.join(datadir, 'log', '*')))
                  + sorted(glob.glob(os.path.join(datadir, 'pg_log', '*'))))
    logs = [p for p in candidates if p and os.path.isfile(p) and os.access(p, os.R_OK)]
    if not logs:
        return None
    return fd_log if fd_log in logs else max(logs, key=os.path.getmtime)


def check_stale_postmaster_pid(datadir: str) -> bool:
    """Report a postmaster.pid left behind by a dead server; True if it would block `pg_ctl start`."""
    import psutil

    try:
        with open(os.path.join(datadir, 'postmaster.pid')) as handle:
            pid = int(handle.readline())
    except (OSError, ValueError):
        return False
    try:
        proc = psutil.Process(pid)
        name, user = proc.name(), proc.username()
    except psutil.NoSuchProcess:
        say('INFO', f'postmaster.pid left over from PID {pid}, which no longer exists: harmless, `pg_ctl start` '
                    'prints "another server might be running" and starts anyway')
        return False
    except psutil.Error:
        return False
    if name in ('postgres', 'postmaster'):
        say('WARN', f'postmaster.pid names PID {pid}, a running postgres that does not answer on the port: it is '
                    'starting, stopping or stuck (see the log)')
        return False
    if user != psutil.Process().username():
        return False  # postgres refuses only if it can signal the PID, i.e. same user
    say('WARN', f'postmaster.pid names PID {pid}, now reused by another of your processes ({name}): postgres will '
                'REFUSE to start ("lock file already exists") until the stale file is removed')
    return True


def diagnose_pg_down(result: dict, port: int, pg_data: str | None, pg_log: str | None, repo: str | None,
                     boot: float | None) -> None:
    datadir, how = find_pg_datadir(port, pg_data, repo)
    if datadir is None:
        say('INFO', 'PostgreSQL data directory not found (pass --pg-data PATH to see why PostgreSQL stopped)')
        result['start'] = ['pg_ctl -D <datadir> -l <datadir>/logfile start']
        return
    result['datadir'] = datadir
    say('INFO', f'no postmaster running; data directory {datadir} ({how})')
    blocking = check_stale_postmaster_pid(datadir)
    logfile = pg_logfile(datadir, pg_log, None)
    if logfile:
        kind, text = how_it_stopped(logfile, boot, PG_CLEAN, PG_FAILED)
        result['stopped'] = kind
        say('FAIL' if kind == 'failed' else 'INFO', f'PostgreSQL log {logfile}: {text}')
        if kind == 'failed' and re.search(PG_PATTERNS['disk full'], text):
            act(10, 'PostgreSQL stopped because the disk/quota was full: make room first (see "Disk space and quota")')
    else:
        say('INFO', f'no PostgreSQL log found in {datadir} (pass --pg-log PATH)')
    result['start'] = ([f'rm {os.path.join(datadir, "postmaster.pid")}   # stale lock file, see above'] if blocking
                       else []) + [f'pg_ctl -D {datadir} -l {logfile or os.path.join(datadir, "logfile")} start']


def check_postgres(profile, pg_data: str | None, pg_log: str | None, days: float, repo: str | None,
                   boot: float | None) -> dict:
    """Return {'ok': DB answers, 'restart_epoch': last time all backends were (re)started, 'datadir': ..., ...}."""
    import psutil

    section('PostgreSQL')
    cfg = profile.storage_config
    host, port = cfg.get('database_hostname', 'localhost'), int(cfg.get('database_port', 5432) or 5432)
    result = {'ok': False, 'down': False, 'restart_epoch': None, 'datadir': None, 'host': host, 'port': port}

    reason = None if host.startswith('/') else tcp_probe(host, port)  # a socket directory: let the query decide
    if reason is None:
        try:
            from aiida import orm

            orm.QueryBuilder().append(orm.User, project='id').limit(1).all()  # opens the connection
            t0 = time.time()
            orm.QueryBuilder().append(orm.Node, project='id').limit(1).all()
            say('OK', f'database {cfg.get("database_name")} @ {host}:{port} answers ({1000 * (time.time() - t0):.0f} ms)')
            result['ok'] = True
        except Exception as exc:
            say('FAIL', f'PostgreSQL @ {host}:{port} does not answer the query: {exc!r}'[:400])
            act(12, 'PostgreSQL does not answer: read the end of its log (path below)')
    else:
        result['down'] = True
        say('FAIL', f'PostgreSQL is NOT reachable at {host}:{port} ({reason}): no verdi command, notebook or daemon '
                    'worker can work')

    if not is_local(host):
        say('INFO', 'remote PostgreSQL: skipping the local checks')
        return result
    proc, datadir, fd_log = find_postmaster(port)
    if proc is None:
        if result['down']:
            diagnose_pg_down(result, port, pg_data, pg_log, repo, boot)
        else:
            say('INFO', 'no postmaster of this user found (system-managed PostgreSQL?): skipping the restart check')
        return result
    result['datadir'] = datadir
    if result['down']:
        say('FAIL', f'the postmaster PID {proc.pid} (datadir {datadir}) is running but does not accept connections on '
                    f'port {port}: it is starting, recovering or shutting down; see its log')
    try:
        start = proc.create_time()
        restart = start
        for child in proc.children():
            try:
                if 'checkpointer' in ' '.join(child.cmdline()):
                    restart = max(restart, child.create_time())
            except psutil.Error:
                pass
    except psutil.Error as exc:
        say('INFO', f'cannot inspect the postmaster: {exc}')
        return result
    result['restart_epoch'] = restart
    if restart - start > 120:
        say('WARN', f'PostgreSQL crash-restarted its backends at {stamp(restart)} '
                    f'(postmaster up since {stamp(start)}, datadir {datadir})')
    else:
        say('OK', f'postmaster PID {proc.pid} up since {stamp(start)}, no crash-restart since (datadir {datadir})')

    # log scan
    logfile = pg_logfile(datadir, pg_log, fd_log)
    if logfile is None:
        say('INFO', 'PostgreSQL log not found (pass --pg-log PATH)')
        return result
    cutoff = dt.datetime.now() - dt.timedelta(days=days)
    hits = defaultdict(list)
    for line in tail_lines(logfile, 8):
        m = re.match(r'(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d)', line)
        if not m or dt.datetime.strptime(m.group(1), '%Y-%m-%d %H:%M:%S') < cutoff:
            continue
        for name, pattern in PG_PATTERNS.items():
            if re.search(pattern, line):
                hits[name].append(line)
    if not hits:
        say('OK', f'no PANIC / disk-full / OOM lines in the last {days:g} days of {logfile}')
    for name, lines in hits.items():
        last_ts = time.mktime(time.strptime(lines[-1][:19], '%Y-%m-%d %H:%M:%S'))
        if last_ts < restart:
            say('INFO', f'PostgreSQL log, {name}: {len(lines)} line(s) in the last {days:g} d, all before the current '
                        f'start ({stamp(restart)}), so already handled; last: {lines[-1][:200]}')
            continue
        if name == 'crash/restart' and last_ts <= restart + 60:
            say('INFO', f'PostgreSQL log, {name}: the current server recovered at its start ({stamp(restart)}) from the '
                        'previous unclean stop (reboot, kill or crash), so already handled; last: '
                        f'{lines[-1][:160]}')
            continue
        say('FAIL' if name in ('disk full', 'crash/restart') else 'WARN',
            f'PostgreSQL log, {name}: {len(lines)} line(s) in the last {days:g} d; last: {lines[-1][:220]}')
        if name == 'disk full':
            act(10, f'PostgreSQL ran out of disk ({lines[-1][:19]}): make sure there is room now (`quota -s`, '
                    'see "Disk space and quota") before restarting anything')
    return result


# ----------------------------------------------------------------------------------------------------------------------
# 2. RabbitMQ broker

RMQ_CLEAN = r'Successfully stopped RabbitMQ|RabbitMQ is asked to stop'
RMQ_FAILED = r'BOOT FAILED|eaddrinuse|Error during startup|could not start'


def find_rabbit_node():
    """(process, listening ports or None) of the local RabbitMQ node (an Erlang beam.smp running `rabbit`)."""
    import psutil

    for proc in psutil.process_iter(['name', 'cmdline']):
        if not (proc.info['name'] or '').startswith('beam') or 'rabbit' not in ' '.join(proc.info['cmdline'] or []):
            continue
        try:
            ports = {c.laddr.port for c in proc.net_connections(kind='inet') if c.status == psutil.CONN_LISTEN}
        except psutil.Error:
            ports = None
        return proc, ports
    return None, None


def rabbit_logfile() -> str | None:
    if os.environ.get('RABBITMQ_LOGS') and os.path.isfile(os.environ['RABBITMQ_LOGS']):
        return os.environ['RABBITMQ_LOGS']
    node = os.environ.get('RABBITMQ_NODENAME') or f'rabbit@{socket.gethostname().split(".")[0]}'
    for logdir in (os.path.join(sys.prefix, 'var', 'log', 'rabbitmq'), '/var/log/rabbitmq'):
        path = os.path.join(logdir, f'{node}.log')
        if os.path.isfile(path) and os.access(path, os.R_OK):
            return path
    return None


def check_broker(profile, boot: float | None) -> dict:
    section('RabbitMQ broker')
    cfg = profile.process_control_config
    host, port = cfg.get('broker_host', '127.0.0.1'), int(cfg.get('broker_port', 5672) or 5672)
    res = {'ok': False, 'down': False, 'host': host, 'port': port}
    reason = tcp_probe(host, port)
    if reason is None:
        say('OK', f'RabbitMQ accepts connections on {host}:{port}')
        res['ok'] = True
        return res
    res['down'] = True
    say('FAIL', f'RabbitMQ is NOT reachable at {host}:{port} ({reason}): the daemon can neither receive nor run '
                'processes, and `verdi process` commands that talk to processes fail')
    if not is_local(host):
        return res
    proc, ports = find_rabbit_node()
    if proc is not None:
        if ports and port not in ports:
            say('FAIL', f'a RabbitMQ node (PID {proc.pid}) is running but listens on {sorted(ports)}, not on {port}: '
                        'check the broker settings of the profile (`verdi profile show`)')
        else:
            say('WARN', f'the RabbitMQ node (PID {proc.pid}, started {stamp(proc.create_time())}) is running but port '
                        f'{port} is closed: it is still booting (re-run in ~30 s) or failed to open its listeners '
                        '(see its log)')
            act(12, 'RabbitMQ is running without listeners: wait ~30 s and re-run; if it persists, '
                    '`rabbitmqctl stop`, then `rabbitmq-server -detached` and read its log')
        return res
    logfile = rabbit_logfile()
    if logfile:
        kind, text = how_it_stopped(logfile, boot, RMQ_CLEAN, RMQ_FAILED)
        res['stopped'] = kind
        say('FAIL' if kind == 'failed' else 'INFO', f'no RabbitMQ node running; log {logfile}: {text}')
    else:
        say('INFO', 'no RabbitMQ node running (log not found)')
    res['start'] = ['rabbitmq-server -detached']
    return res


# ----------------------------------------------------------------------------------------------------------------------
# 3. disk and quota


def to_kib(token: str) -> int | None:
    """'44588M' / '45656000' / '50G*' -> KiB (plain numbers are 1 KiB blocks)."""
    m = re.fullmatch(r'(\d+(?:\.\d+)?)([KMGT]?)\*?', token, flags=re.IGNORECASE)
    if not m:
        return None
    return int(float(m.group(1)) * 1024 ** 'KMGT'.index(m.group(2).upper() or 'K'))


def check_disk(paths: dict[str, str | None]) -> None:
    section('Disk space and quota')
    out = run_cmd(['quota', '-w'], timeout=30)
    if out is None:
        say('INFO', '`quota` not available or failed, skipping the quota check')
    else:
        found = False
        for line in out.splitlines():
            tok = line.split()
            if len(tok) < 4:
                continue
            used, soft, hard = (to_kib(t) for t in tok[1:4])
            if None in (used, soft, hard) or not (soft or hard):
                continue
            found = True
            soft = soft or hard
            hard = hard or soft
            msg = (
                f'quota {tok[0]}: {used / 2**20:.1f} GiB used, soft {soft / 2**20:.1f} GiB, '
                f'hard {hard / 2**20:.1f} GiB ({100 * used / soft:.0f}% of soft)'
            )
            if used >= 0.98 * hard or used >= soft:
                say('FAIL', msg)
                act(10, f'free space on {tok[0]} (quota almost full) BEFORE anything else: PostgreSQL crashes when it '
                        'cannot write')
            elif used >= 0.85 * soft:
                say('WARN', msg + '  <- little headroom, PostgreSQL panics when the quota is hit')
                act(15, f'free some space on {tok[0]}: the quota has less than 15% headroom')
            else:
                say('OK', msg)
        if not found:
            say('INFO', 'no user quota reported')

    by_dev: dict[int, list[tuple[str, str]]] = defaultdict(list)
    for label, path in paths.items():
        if path and os.path.exists(path):
            by_dev[os.stat(path).st_dev].append((label, path))
    for entries in by_dev.values():
        usage = shutil.disk_usage(entries[0][1])
        frac = usage.used / usage.total
        labels = ', '.join(f'{label} ({path})' for label, path in entries)
        msg = f'filesystem of {labels}: {100 * frac:.0f}% used, {usage.free / 2**30:.0f} GiB free'
        say('FAIL' if frac > 0.98 else 'WARN' if frac > 0.95 else 'OK', msg)
        if frac > 0.98:
            act(10, f'free space on the filesystem holding {labels}')


# ----------------------------------------------------------------------------------------------------------------------
# 4. daemon log signatures

LOG_PATTERNS = {
    'disk full': (r'No space left on device|Disk quota exceeded', 'the disk/quota was full'),
    'DB connection lost': (
        r'server closed the connection unexpectedly|PendingRollbackError|Can.t reconnect until invalid transaction'
        r'|terminating connection due to administrator command',
        'the worker lost its PostgreSQL connection; it never recovers by itself',
    ),
    'SSH key/auth': (
        r'Invalid key|encountered EC key|not a valid \w+ private key|PasswordRequiredException|Authentication failed'
        r'|AuthenticationException',
        'paramiko could not authenticate (key format or expired certificate)',
    ),
    'transport task failed': (
        r'Pausing after failed transport task|maximum attempts \d+ of calling \S+, exceeded|update_calculation failed',
        'transport tasks failed 5 times -> the CalcJobs were paused',
    ),
    'Slurm hiccup': (r'slurm_load_jobs error|Socket timed out on send/recv', 'squeue failed (usually transient)'),
    'RabbitMQ': (
        r'PRECONDITION_FAILED|consumer_timeout|delivery acknowledgement on channel|AMQPConnectionError'
        r'|ChannelInvalidStateError|ConnectionClosed',
        'broker connection/channel problems',
    ),
    'too many open files': (r'Too many open files', 'file-descriptor limit reached'),
    'out of memory': (r'MemoryError|Cannot allocate memory', 'out of memory'),
}
LOG_LINE = re.compile(r'(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d) \[(\d+)\] \|(.*)')


def scan_daemon_log(path: str, megabytes: float) -> dict:
    data = {'last_by_pid': {}, 'hits': defaultdict(list), 'last_line': None, 'path': path, 'first_line': None}
    if not os.path.isfile(path):
        return data
    for line in tail_lines(path, megabytes):
        m = LOG_LINE.match(line)
        if not m:
            continue
        ts, pid, text = m.group(1), int(m.group(2)), m.group(3)
        data['first_line'] = data['first_line'] or ts
        data['last_line'] = ts
        data['last_by_pid'][pid] = ts
        for name, (pattern, _) in LOG_PATTERNS.items():
            if re.search(pattern, text):
                data['hits'][name].append((ts, pid))
    return data


def report_daemon_log(data: dict, megabytes: float, recent_h: float, workers: dict) -> None:
    section(f'Daemon log signatures (last {megabytes:g} MB of {data["path"]})')
    if data['last_line'] is None:
        say('INFO', 'daemon log empty or missing')
        return
    say('INFO', f'scanned {data["first_line"]} -> {data["last_line"]}; WARN only if a current worker '
                f'{sorted(workers)} hit it in the last {recent_h:g} h')
    if not data['hits']:
        say('OK', 'no known error signature')
    cutoff = (dt.datetime.now() - dt.timedelta(hours=recent_h)).strftime('%Y-%m-%d %H:%M:%S')
    for name, hits in data['hits'].items():
        pids = sorted({pid for _, pid in hits})
        current = sorted({pid for ts, pid in hits if pid in workers and ts >= cutoff})
        level = 'WARN' if current and name != 'Slurm hiccup' else 'INFO'
        note = f' <- current worker(s) {current}' if current else (' (workers no longer running)' if not
                                                                    set(pids) & set(workers) else '')
        say(level, f'{name}: {len(hits)} line(s), {hits[0][0]} -> {hits[-1][0]}, workers {pids} '
                   f'- {LOG_PATTERNS[name][1]}{note}')


# ----------------------------------------------------------------------------------------------------------------------
# 5. daemon workers


def proc_sample(pid: int, seconds: float = 2.0) -> tuple[Counter, float | None, int | None]:
    """Sample the main-thread wait channel, its context-switch rate and the bytes read+written by the process."""

    def switches():
        try:
            with open(f'/proc/{pid}/task/{pid}/status') as handle:
                for line in handle:
                    if line.startswith('voluntary_ctxt_switches'):
                        return int(line.split()[1])
        except OSError:
            return None

    def io_bytes():  # rchar/wchar include socket traffic, e.g. SFTP transfers of the paramiko thread
        try:
            with open(f'/proc/{pid}/io') as handle:
                fields = dict(line.split(':') for line in handle)
            return int(fields['rchar']) + int(fields['wchar'])
        except (OSError, KeyError, ValueError):
            return None

    chans: Counter = Counter()
    s0, b0, t0 = switches(), io_bytes(), time.time()
    for _ in range(5):
        try:
            with open(f'/proc/{pid}/wchan') as handle:
                chans[handle.read().strip() or 'running'] += 1
        except OSError:
            pass
        time.sleep(seconds / 5)
    s1, b1 = switches(), io_bytes()
    rate = (s1 - s0) / (time.time() - t0) if None not in (s0, s1) else None
    io = b1 - b0 if None not in (b0, b1) else None
    return chans, rate, io


def stale_daemon_pid(client) -> tuple[int | None, str | None]:
    """(pid, None) if the circus daemon of the PID file is alive, (pid, why) if the file is stale, (None, None) if absent.

    Same test as aiida-core (DaemonClient._check_pid_file): the PID must be a `verdi daemon start-circus` of this user.
    """
    import psutil

    pid = client.get_daemon_pid()
    if pid is None:
        return None, None
    try:
        proc = psutil.Process(pid)
        cmd = proc.cmdline()
        if not any(c in cmd for c in ('start-circus', 'circusd')):
            return pid, f'PID {pid} is now another process (`{" ".join(cmd)[:80]}`)'
        if proc.username() != psutil.Process().username():
            return pid, f'PID {pid} belongs to user {proc.username()}'
    except psutil.NoSuchProcess:
        return pid, f'PID {pid} no longer exists'
    except psutil.AccessDenied:
        return pid, f'PID {pid} belongs to another user'
    return pid, None


def check_daemon(log: dict, pg: dict, hung_min: float, boot: float | None) -> dict:
    import psutil
    from aiida.engine.daemon.client import get_daemon_client

    section('Daemon workers')
    client = get_daemon_client()
    workers = {}
    pid, stale = stale_daemon_pid(client)
    if pid is None:
        say('WARN', 'the daemon is NOT running')
        return {'running': False, 'workers': workers}
    if stale:
        mtime = os.path.getmtime(client.circus_pid_file)
        by_reboot = boot is not None and mtime < boot
        say('WARN', f'the daemon is NOT running, but its PID file is stale: {stale}. '
                    + (f'The reboot of {stamp(boot)} killed the daemon (PID file written {stamp(mtime)}). ' if by_reboot
                       else 'The daemon died without cleaning up. ')
                    + '`verdi status` complains about it; `verdi daemon start` removes it. Do not kill that PID.')
        return {'running': False, 'stale_pid': True, 'killed_by_reboot': by_reboot, 'workers': workers}
    try:
        info = client.get_worker_info(timeout=20)['info']
    except Exception as exc:
        say('FAIL', f'circus does not answer: {exc!r}')
        act(40, 'circus is not responding: `verdi daemon stop` (if it hangs, kill the circusd PID '
                f'{pid}), then `verdi daemon start`')
        return {'running': True, 'workers': workers}

    say('OK', f'daemon PID {pid} running with {len(info)} worker(s)')
    pg_port = pg.get('port', 5432)
    restart = pg.get('restart_epoch')
    for spid, winfo in sorted(info.items()):
        wpid = int(spid)
        created = float(winfo.get('create_time', 0))
        chans, rate, io = proc_sample(wpid)
        n_pg, ssh_peers, rmq_ports = 0, [], []
        try:
            for conn in psutil.Process(wpid).net_connections(kind='inet'):
                if not conn.raddr or conn.status != psutil.CONN_ESTABLISHED:
                    continue
                if conn.raddr.port == pg_port:
                    n_pg += 1
                elif conn.raddr.port == 22:
                    ssh_peers.append(conn.raddr.ip)
                elif conn.raddr.port == 5672:
                    rmq_ports.append(conn.laddr.port)
        except psutil.Error:
            pass
        last_log = log['last_by_pid'].get(wpid)
        # seconds since the worker last wrote to the log (or since it started, if it never did)
        last_epoch = time.mktime(time.strptime(last_log, '%Y-%m-%d %H:%M:%S')) if last_log else created
        silent = time.time() - max(last_epoch, created)
        workers[wpid] = {'created': created, 'rmq_ports': rmq_ports, 'chans': chans, 'rate': rate}
        chan_txt = ','.join(f'{k}x{v}' for k, v in chans.most_common())
        rate_txt = '?' if rate is None else f'{rate:.0f}/s'
        io_txt = '?' if io is None else f'{io / 1024:.0f} KiB'
        say('INFO', f'worker {wpid}: started {stamp(created)}, last log line {last_log or "none in scanned tail"} '
                    f'({age(silent)} ago), main thread [{chan_txt}] {rate_txt}, I/O in 2 s {io_txt}, '
                    f'DB conns {n_pg}, SSH conns {len(ssh_peers)}')

        poisoned = restart is not None and created < restart
        if poisoned:
            workers[wpid]['poisoned'] = True
            say('FAIL', f'worker {wpid} was started BEFORE the PostgreSQL restart of {stamp(restart)}: its DB session '
                        f'is dead (PendingRollbackError) and it will not advance any process'
                        + ('' if n_pg else ' (and it has no DB connection at all)'))
        # core.ssh runs every remote command in a `while True: ... time.sleep(0.01)` loop on the event-loop thread:
        # that signature alone only means "busy in an SSH command" (normal during uploads/retrievals).
        in_ssh = chans.get('hrtimer_nanosleep', 0) >= 4 and (rate or 0) > 50
        if in_ssh and (io or 0) < 64 * 1024 and silent > 60 * hung_min:
            workers[wpid]['hung_like'] = True
            say('FAIL', f'worker {wpid} looks FROZEN: main thread spinning in the core.ssh exec loop, no I/O, and no '
                        f'log line for {age(silent)}: a half-open SSH connection (confirm with RPC timeouts below)')
        elif in_ssh:
            workers[wpid]['busy'] = True
            say('INFO', f'worker {wpid} is inside a blocking SSH command right now (normal while transferring; it '
                        f'is frozen only if this persists with no I/O and no log line for > {hung_min:g} min)')
    return {'running': True, 'workers': workers, 'client': client}


# ----------------------------------------------------------------------------------------------------------------------
# 6. RabbitMQ process queue


def check_rabbitmq(profile, daemon: dict, n_active: int | None) -> dict:
    section('RabbitMQ process queue')
    env = dict(os.environ, PATH=env_path())
    ctl = shutil.which('rabbitmqctl', path=env['PATH'])
    res = {'messages': None}
    if ctl is None:
        say('INFO', 'rabbitmqctl not found, skipping the queue check')
        return res
    queue = f'aiida-{profile.uuid}.process.queue'
    out = run_cmd([ctl, 'list_queues', '-q', 'name', 'messages', 'messages_ready', 'messages_unacknowledged',
                   'consumers'], env=env)
    if out is None:
        say('WARN', 'rabbitmqctl list_queues failed (is RabbitMQ running? `verdi status`)')
        return res
    row = next((line.split() for line in out.splitlines() if line.split()[:1] == [queue]), None)
    if row is None or not all(t.isdigit() for t in row[1:5]):
        say('WARN', f'process queue {queue} not found')
        return res
    messages, ready, unacked, consumers = map(int, row[1:5])
    res.update(messages=messages, ready=ready, unacked=unacked, consumers=consumers)
    n_workers = len(daemon.get('workers', {}))
    say('INFO', f'process queue: {messages} task(s) ({unacked} held by workers, {ready} waiting), '
                f'{consumers} consumer(s) for {n_workers} worker(s)')
    if daemon.get('running') and consumers != n_workers:
        say('WARN', f'{consumers} queue consumers but {n_workers} workers: some worker lost its RabbitMQ channel')
    if daemon.get('running') and ready:
        say('WARN', f'{ready} task(s) not picked up: workers at their slot limit (`verdi daemon incr`) or not consuming')

    if n_active is None:
        say('INFO', 'active processes unknown (database not checked): skipping the task count')
        return res
    missing = n_active - messages
    res['missing'] = missing
    if missing > 0:
        say('FAIL', f'{n_active} active processes but only {messages} task(s) in RabbitMQ: {missing} process(es) have '
                    'NO task. If a worker still holds them in memory they look fine now, but after any daemon restart '
                    'they become zombies that nothing will resume')
    elif missing < 0:
        say('WARN', f'{-missing} more tasks than active processes (duplicates or tasks of terminated processes)')
        act(45, 'clean the duplicated/stale tasks with the daemon stopped: `verdi process repair`')
    else:
        say('OK', f'every active process has exactly one task ({messages})')

    # per-worker view: channels -> connection -> local port -> worker pid
    chans = run_cmd([ctl, 'list_channels', '-q', 'connection', 'consumer_count', 'messages_unacknowledged'], env=env)
    conns = run_cmd([ctl, 'list_connections', '-q', 'pid', 'peer_port'], env=env)
    if chans and conns and daemon.get('workers'):
        port_of = {}
        for line in conns.splitlines():
            tok = line.split()
            if len(tok) == 2 and tok[1].isdigit():
                port_of[tok[0]] = int(tok[1])
        held, subs = Counter(), Counter()
        for line in chans.splitlines():
            tok = line.split()
            if len(tok) != 3 or tok[0] not in port_of or not (tok[1].isdigit() and tok[2].isdigit()):
                continue
            held[port_of[tok[0]]] += int(tok[2])
            subs[port_of[tok[0]]] = max(subs[port_of[tok[0]]], int(tok[1]))
        for pid, w in daemon['workers'].items():
            h = sum(held[p] for p in w['rmq_ports'])
            s = sum(subs[p] for p in w['rmq_ports'])
            say('INFO', f'worker {pid}: holds {h} task(s), {s} RPC subscriber(s) '
                        f'(~{max(s - 1, 0)} processes loaded -> ~{max(s - 1 - h, 0)} without task)')
    return res


# ----------------------------------------------------------------------------------------------------------------------
# 7. processes in the database


def check_processes(stale_min: float, daemon: dict) -> dict:
    from aiida import orm
    from aiida.engine.utils import get_process_state_change_timestamp

    section('Active processes (database)')
    rows = orm.QueryBuilder().append(
        orm.ProcessNode,
        filters={'attributes.process_state': {'in': ACTIVE}},
        project=['id', 'process_type', 'attributes.process_state', 'attributes.paused'],
    ).all()
    procs = {pk: {'type': (ptype or '?').split(':')[-1], 'state': st, 'paused': bool(pa)} for pk, ptype, st, pa in rows}
    last = get_process_state_change_timestamp()
    since = (dt.datetime.now(dt.timezone.utc) - last).total_seconds() if last else None
    progressing = bool(procs) and since is not None and since < 60 * stale_min
    msg = (f'{len(procs)} active process(es); last process state change: '
           f'{last.astimezone().strftime("%Y-%m-%d %H:%M:%S") if last else "?"}'
           + (f' ({age(since)} ago)' if last else ''))
    say('OK' if progressing else 'INFO', msg + (' -> the engine is making progress' if progressing else ''))
    for (ptype, st), n in sorted(Counter((p['type'], p['state']) for p in procs.values()).items()):
        echo(f'         {n:5d}  {ptype:<40s} {st}')
    paused = [pk for pk, p in procs.items() if p['paused']]
    if paused:
        say('WARN', f'{len(paused)} process(es) paused in the DB: {short_pks(paused)}')
        act(70, 'after fixing the cause: `verdi process play --all` (or explicit pks)')

    # CalcJobs: transport state and the last time somebody polled the scheduler
    qb = orm.QueryBuilder().append(
        orm.CalcJobNode, tag='calc',
        filters={'attributes.process_state': {'in': ACTIVE}},
        project=['id', 'attributes.state', 'attributes.scheduler_state', 'attributes.scheduler_lastchecktime',
                 'attributes.job_id', 'attributes.paused'],
    ).append(orm.Computer, with_node='calc', project=['label'])
    calcs = {}
    for pk, cstate, sstate, lastcheck, job_id, pa, comp in qb.all():
        calcs[pk] = {'state': cstate, 'sched': sstate, 'lastcheck': lastcheck, 'job_id': job_id, 'paused': bool(pa),
                     'computer': comp}
    if not calcs:
        return {'procs': procs, 'calcs': calcs}
    say('INFO', 'CalcJobs by (transport state, scheduler state): '
                + ', '.join(f'{k}={v}' for k, v in Counter((c['state'], c['sched']) for c in calcs.values()).items()))
    transient = [pk for pk, c in calcs.items() if c['state'] in TRANSIENT_CALC_STATES]
    if transient:
        say('INFO', f'{len(transient)} CalcJob(s) in upload/submit/retrieve/stash/parse: {short_pks(transient)} '
                    '(a full daemon restart while they are mid-transfer is the risky case, aiida-core #7783)')

    now = time.time()
    workers = daemon.get('workers', {})
    if not daemon.get('running') or not workers:
        say('INFO', 'daemon not running: nobody polls the scheduler, skipping the staleness check')
        return {'procs': procs, 'calcs': calcs}
    # a job cannot have been polled before the worker that holds it started: count from the newest worker start
    started = max(w['created'] for w in workers.values())
    ages = {}
    for pk, c in calcs.items():
        if c['state'] == 'withscheduler' and not c['paused'] and c['lastcheck']:
            checked = dt.datetime.fromisoformat(c['lastcheck']).timestamp()
            ages[pk] = (now - max(checked, started), now - checked)
    if ages:
        stale = [pk for pk, (a, _) in ages.items() if a > 60 * stale_min]
        if len(stale) == len(ages):
            newest = min(raw for _, raw in ages.values())
            say('FAIL', f'none of the {len(ages)} CalcJobs with the scheduler has been polled for {age(newest)} '
                        f'(workers up for {age(now - started)}): no worker is talking to the scheduler')
        elif stale:
            say('WARN', f'{len(stale)}/{len(ages)} CalcJobs not polled for > {stale_min:g} min: {short_pks(stale)}')
        else:
            not_yet = [pk for pk, (_, raw) in ages.items() if raw > 60 * stale_min]
            say('OK', f'{len(ages) - len(not_yet)}/{len(ages)} CalcJobs with the scheduler polled recently'
                      + (f'; {len(not_yet)} not yet polled since the workers started {age(now - started)} ago '
                         '(fine if the workers are busy)' if not_yet else ''))
    return {'procs': procs, 'calcs': calcs}


# ----------------------------------------------------------------------------------------------------------------------
# 8. RPC ping of every active process


def check_rpc(procs: dict, timeout: float, rmq: dict, daemon: dict) -> dict:
    import kiwipy
    from aiida.manage import get_manager

    section('RPC ping of the active processes')
    if not procs:
        say('OK', 'nothing to ping')
        return {}
    controller = get_manager().get_process_controller()
    results, futures = {}, {}
    for pk in procs:
        try:
            futures[pk] = controller.get_status(pk)
        except Exception as exc:
            results[pk] = exc
    deadline = time.time() + timeout
    for pk, fut in futures.items():
        try:
            res = fut.result(timeout=max(0.1, deadline - time.time()))
            while isinstance(res, cf.Future):
                res = res.result(timeout=max(0.1, deadline - time.time()))
            results[pk] = res
        except Exception as exc:
            results[pk] = exc

    groups = defaultdict(list)
    for pk, res in results.items():
        if isinstance(res, dict):
            in_worker = res.get('paused') in (True, 'True')
            if in_worker and not procs[pk]['paused']:
                groups['hidden-paused'].append(pk)
            elif in_worker:
                groups['paused'].append(pk)
            else:
                groups['ok'].append(pk)
        elif isinstance(res, kiwipy.UnroutableError):
            groups['unreachable'].append(pk)
        elif isinstance(res, (TimeoutError, cf.TimeoutError, kiwipy.TimeoutError)):
            groups['timeout'].append(pk)
        else:
            groups[f'error {type(res).__name__}'].append(pk)

    def by_type(pks):
        return ', '.join(f'{t} {n}' for t, n in Counter(procs[pk]['type'] for pk in pks).most_common())

    if groups.get('ok'):
        say('OK', f'{len(groups["ok"])} answer and are running in a worker ({by_type(groups["ok"])})')
    if groups.get('paused'):
        say('WARN', f'{len(groups["paused"])} paused (DB and worker agree): {short_pks(groups["paused"])}')
    if groups.get('hidden-paused'):
        pks = groups['hidden-paused']
        say('FAIL', f'{len(pks)} paused INSIDE the worker while the DB says not paused (aiida-core #6569): '
                    f'`play --all` misses them: {short_pks(pks)}')
        act(60, f'verdi process play {" ".join(map(str, sorted(pks)))}')
    if groups.get('unreachable'):
        pks = groups['unreachable']
        missing = rmq.get('missing')
        if missing is not None and missing <= 0 and daemon.get('running'):
            # every active process has its task: these were handed to a worker that has not loaded them yet
            say('WARN', f'{len(pks)} not loaded by any worker yet ({by_type(pks)}), but RabbitMQ has a task for every '
                        'active process: a busy worker took them and will load them. Do NOT revive them (it would '
                        f'duplicate them): {short_pks(pks)}')
        else:
            say('FAIL', f'{len(pks)} UNREACHABLE (no worker has them loaded): {short_pks(pks)} ({by_type(pks)})')
            act(50, 'unreachable processes without task: `verdi daemon stop`, `verdi process repair`, '
                    '`verdi daemon start <N>`; or, with the daemon running, '
                    f'`verdi devel rabbitmq tasks revive --force {" ".join(map(str, sorted(pks)))}`')
    if groups.get('timeout'):
        pks = groups['timeout']
        frozen = [pid for pid, w in daemon.get('workers', {}).items() if w.get('hung_like')]
        if frozen:
            say('FAIL', f'{len(pks)} did not answer within {timeout:g} s and worker(s) {frozen} look frozen: '
                        f'{short_pks(pks)}')
        else:
            say('WARN', f'{len(pks)} did not answer within {timeout:g} s: their worker is busy in blocking SSH '
                        'transfers (core.ssh blocks the event loop, normal after a restart or with many uploads/'
                        f'retrievals). Re-run in 10-15 min; it is a problem only if it persists: {short_pks(pks)}')
    for key in [k for k in groups if k.startswith('error')]:
        say('WARN', f'{len(groups[key])} RPC {key}: {short_pks(groups[key])}')
    try:
        get_manager().reset_broker()  # close the communicator thread so the command exits cleanly
    except Exception:
        pass
    return groups


# ----------------------------------------------------------------------------------------------------------------------
# 9. SSH credentials and (optionally) the remote scheduler


def check_key(path: str, transport_type: str) -> None:
    if not os.path.isfile(path):
        say('FAIL', f'key_filename {path} does not exist')
        return
    if transport_type == 'core.ssh':
        import paramiko

        loaded, errors = False, []
        for cls in (paramiko.ECDSAKey, paramiko.Ed25519Key, paramiko.RSAKey):
            try:
                cls.from_private_key_file(path)
                loaded = True
                break
            except paramiko.PasswordRequiredException:
                errors.append('passphrase-protected')
                break
            except Exception as exc:
                errors.append(f'{cls.__name__}: {exc}')
        with open(path) as handle:
            header = handle.readline().strip()
        if loaded:
            say('OK', f'paramiko can load {path} ({header.strip("-")})')
        else:
            say('FAIL', f'paramiko CANNOT load {path} ({header.strip("-")}): {"; ".join(errors)[:200]}')
            if 'OPENSSH' in header:
                act(20, f'convert the key to PEM for paramiko: `ssh-keygen -p -m PEM -f {path}` (empty passphrase), '
                        'then `verdi computer test <computer>`')
    cert = path + '-cert.pub'
    if os.path.isfile(cert):
        out = run_cmd(['ssh-keygen', '-L', '-f', cert], timeout=20) or ''
        m = re.search(r'Valid: from (\S+) to (\S+)', out)
        if m and m.group(2) != 'forever':
            expiry = dt.datetime.fromisoformat(m.group(2))
            left = (expiry - dt.datetime.now()).total_seconds()
            if left < 0:
                say('FAIL', f'SSH certificate {cert} EXPIRED at {expiry} ({age(left)} ago)')
                act(20, 'renew the SSH certificate, convert the new key to PEM if paramiko cannot load it, '
                        'then `verdi process play --all`')
            else:
                say('WARN' if left < 7200 else 'OK', f'SSH certificate valid until {expiry} ({age(left)} left)')
                if left < 7200:
                    act(25, 'the SSH certificate expires in less than 2 h: renew it before it pauses the CalcJobs')


def remote_query(computer_pk: int, job_ids: list[str], timeout: float) -> tuple[dict | None, str | None]:
    out: dict = {}

    def target():
        from aiida import orm

        try:
            # ORM objects are bound to the thread-local session: reload them in this thread
            computer = orm.load_computer(computer_pk)
            authinfo = computer.get_authinfo(orm.User.collection.get_default())
            with authinfo.get_transport() as transport:
                scheduler = computer.get_scheduler()
                scheduler.set_transport(transport)
                out['jobs'] = scheduler.get_jobs(jobs=job_ids, as_dict=True)
        except Exception as exc:
            out['error'] = repr(exc)

    thread = threading.Thread(target=target, daemon=True)
    thread.start()
    thread.join(timeout)
    if thread.is_alive():
        return None, f'no answer within {timeout:g} s (SSH connection hanging)'
    return out.get('jobs'), out.get('error')


def check_remote(calcs: dict, do_remote: bool, timeout: float) -> None:
    from aiida import orm

    section('SSH credentials' + (' and remote scheduler' if do_remote else ''))
    by_comp = defaultdict(list)
    for pk, c in calcs.items():
        by_comp[c['computer']].append(pk)
    if not by_comp:
        say('OK', 'no active CalcJob, nothing to check')
        return
    user = orm.User.collection.get_default()
    for label, pks in by_comp.items():
        computer = orm.load_computer(label)
        authinfo = computer.get_authinfo(user)
        params = authinfo.get_auth_params()
        say('INFO', f'computer {label}: {computer.transport_type} -> {params.get("username")}@{computer.hostname}, '
                    f'{len(pks)} active CalcJob(s)')
        if params.get('key_filename'):
            check_key(os.path.expanduser(params['key_filename']), computer.transport_type)
        if not do_remote:
            continue
        job_ids = sorted({str(calcs[pk]['job_id']) for pk in pks if calcs[pk]['job_id']})
        if not job_ids:
            continue
        jobs, error = remote_query(computer.pk, job_ids, timeout)
        if error:
            say('FAIL', f'{label}: transport/scheduler query failed: {error[:300]}')
            act(20, f'`verdi computer test {label}` to see why AiiDA cannot reach {label}')
            continue
        states = Counter(str(getattr(j.job_state, 'value', j.job_state)) for j in jobs.values())
        gone = [pk for pk in pks if str(calcs[pk]['job_id']) not in jobs and calcs[pk]['state'] == 'withscheduler']
        say('OK', f'{label}: scheduler knows {len(jobs)}/{len(job_ids)} job(s): {dict(states)}')
        if gone:
            say('WARN', f'{len(gone)} CalcJob(s) still `withscheduler` in AiiDA are already finished on {label}: '
                        f'{short_pks(gone)} (AiiDA will retrieve them once a healthy worker polls)')


# ----------------------------------------------------------------------------------------------------------------------
# 10. synthesis


def synthesize(pg: dict, broker: dict, daemon: dict, rmq: dict, procs: dict, rpc: dict, boot: float | None) -> int:
    """Print the diagnosis and the ordered list of actions; return the exit code (0 ok, 1 warnings, 2 failures)."""
    workers = daemon.get('workers', {})
    poisoned = [pid for pid, w in workers.items() if w.get('poisoned')]
    hung = [pid for pid, w in workers.items() if w.get('hung_like')]
    transient = [pk for pk, c in procs.get('calcs', {}).items() if c['state'] in TRANSIENT_CALC_STATES]
    n_start = '<N>' if not workers else str(len(workers))
    stale_note = ' (it also removes the stale PID file)' if daemon.get('stale_pid') else ''

    start = (pg.get('start') or []) + (broker.get('start') or [])
    if start:
        env = conda_env_name()
        act(11, 'start the services (they are not system services: nothing restarts them after a reboot)'
                + (f'; `pg_ctl: command not found` means the `{env}` env is not active:' if env else ':'),
            *([f'    conda activate {env}'] if env else []), *(f'    {cmd}' for cmd in start))
    if pg.get('down') or broker.get('down'):
        if daemon.get('running'):
            act(13, 'the daemon is running without its services: once they answer, re-run `atools doctor`; workers '
                    'started before PostgreSQL came back must be replaced (it will say how)')
        else:
            act(13, 'once they answer, re-run `atools doctor` BEFORE starting the daemon: it checks the active '
                    f'processes and their RabbitMQ tasks; then `verdi daemon start <N>`{stale_note}')
    elif procs.get('procs') and not daemon.get('running'):
        act(40, 'the daemon is stopped: `verdi process repair --dry-run`, then `verdi daemon start <N>`' + stale_note)
    elif daemon.get('stale_pid'):
        act(40, f'stale daemon PID file: `verdi daemon start <N>` when you need the daemon{stale_note}')

    if (rmq.get('missing') or 0) > 0 and not poisoned:
        act(40, 'recreate the missing tasks with the daemon stopped: `verdi daemon stop`, '
                f'`verdi process repair --dry-run`, `verdi process repair`, `verdi daemon start {n_start}`')

    if poisoned:
        all_dead = len(poisoned) == len(workers)
        act(40, f'worker(s) {poisoned} lost PostgreSQL: they must be replaced. '
                + ('All workers are affected, so restart the whole daemon:' if all_dead else
                   f'Either `kill -KILL {" ".join(map(str, poisoned))}` (circus respawns them) or restart everything:'),
            '    verdi daemon stop',
            '    verdi process repair --dry-run        # lists processes without task',
            '    verdi process repair                  # recreates them (close notebooks or answer y to drop their DB '
            'connections)',
            f'    verdi daemon start {n_start}')
        if transient:
            act(39, f'{len(transient)} CalcJob(s) are mid-transfer ({short_pks(transient, 10)}): their worker cannot '
                    'finish anyway, but check them after the restart (#7783)')

    if hung:
        act(30, f'worker(s) {hung} look frozen on SSH: `kill -KILL {" ".join(map(str, hung))}` (SIGTERM is ignored); '
                'circus respawns them and RabbitMQ requeues their tasks; no full restart needed. Check first that '
                'their CalcJobs are not mid-transfer (#7783)')
    elif rpc.get('timeout') or rpc.get('unreachable'):
        act(80, 'workers are busy, not frozen: do NOT kill or restart them'
                + (f' ({len(transient)} CalcJobs are mid-transfer, #7783)' if transient else '')
                + '; re-run `atools doctor` in 10-15 min')

    act(90, 're-run `atools doctor` after each step; afterwards, `verdi process play <pks>` for any process reported '
            '"paused INSIDE the worker" (#6569)')

    section('Diagnosis')
    killed = [name for name, res in (('PostgreSQL', pg), ('RabbitMQ', broker)) if res.get('stopped') == 'reboot']
    killed += ['the daemon'] if daemon.get('killed_by_reboot') else []
    if killed:
        names = ', '.join(killed[:-1]) + ' and ' + killed[-1] if len(killed) > 1 else killed[0]
        echo(f'The machine rebooted at {stamp(boot)}; the reboot killed {names}.')
    fails = [t for lvl, t in FINDINGS if lvl == 'FAIL']
    warns = [t for lvl, t in FINDINGS if lvl == 'WARN']
    if not fails and not warns:
        say('OK', 'nothing wrong detected. If processes still do not move, they may just be queued on the cluster '
                  '(try --remote).')
        return 0
    echo(f'{len(fails)} failure(s), {len(warns)} warning(s). Suggested order of operations:')
    n = 0
    for prio in sorted(ACTIONS):
        for line in ACTIONS[prio]:
            if line.startswith('    '):
                echo(f'      {line}')
            else:
                n += 1
                echo(f'  {n:2d}. {line}')
    return 2 if fails else 1


# ----------------------------------------------------------------------------------------------------------------------


def run(profile_name: str | None = None, *, log_mb: float = 40, days: float = 7, recent_h: float = 48,
        stale_min: float = 30, rpc_timeout: float = 20, hung_min: float = 15, no_rpc: bool = False,
        remote: bool = False, remote_timeout: float = 90, pg_data: str | None = None, pg_log: str | None = None,
        color: bool | None = None, debug: bool = False) -> int:
    """Run all the checks and print the report; return the exit code (0 ok, 1 warnings, 2 failures)."""
    global _COLOR, _DEBUG
    _COLOR, _DEBUG = color, debug
    FINDINGS.clear()
    ACTIONS.clear()

    from aiida import load_profile
    from aiida.engine.daemon.client import get_daemon_client

    profile = load_profile(profile_name, allow_switch=True)  # reads the config only: works with PostgreSQL down
    boot = boot_epoch()
    echo(f'AiiDA doctor - profile {profile.name} - {dt.datetime.now():%Y-%m-%d %H:%M:%S} - '
         f'{socket.gethostname().split(".")[0]} up since {stamp(boot)}' + (f' ({age(time.time() - boot)})' if boot else ''))

    log_path = get_daemon_client().daemon_log_file
    repo = profile.storage_config.get('repository_uri', '').replace('file://', '') or None
    pg = guarded('PostgreSQL', check_postgres, profile, pg_data, pg_log, days, repo, boot, default={})
    broker = guarded('RabbitMQ broker', check_broker, profile, boot, default={})
    guarded('disk', check_disk, {'home': os.path.expanduser('~'), 'PostgreSQL data': pg.get('datadir'),
                                 'file repository': os.path.realpath(repo) if repo else None,
                                 'daemon log': os.path.dirname(log_path)})
    log = guarded('daemon log', scan_daemon_log, log_path, log_mb,
                  default={'last_by_pid': {}, 'hits': {}, 'last_line': None, 'path': log_path, 'first_line': None})
    daemon = guarded('daemon', check_daemon, log, pg, hung_min, boot, default={})

    procs = {'procs': {}, 'calcs': {}}
    if pg.get('ok'):
        procs = guarded('processes', check_processes, stale_min, daemon, default=None) or procs
    else:
        section('Active processes (database)')
        say('INFO', 'skipped: the database does not answer')
    n_active = len(procs['procs']) if pg.get('ok') else None
    rmq, rpc = {}, {}
    if not broker.get('ok'):
        section('RabbitMQ process queue')
        say('INFO', 'skipped: RabbitMQ does not answer')
    else:
        rmq = guarded('RabbitMQ queue', check_rabbitmq, profile, daemon, n_active, default={})
        if not no_rpc and pg.get('ok'):
            rpc = guarded('RPC', check_rpc, procs['procs'], rpc_timeout, rmq, daemon, default={})
    if pg.get('ok'):
        guarded('SSH/remote', check_remote, procs['calcs'], remote, remote_timeout)
    guarded('daemon log', report_daemon_log, log, log_mb, recent_h, daemon.get('workers', {}))
    return synthesize(pg, broker, daemon, rmq, procs, rpc, boot)
