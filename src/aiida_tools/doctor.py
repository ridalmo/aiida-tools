"""`atools doctor`: read-only health check of an AiiDA profile whose processes look stuck.

It never changes anything: it prints what is wrong and the commands that fix it, in order.

Failure modes it recognises (all seen in production):
  * PostgreSQL / RabbitMQ not running (e.g. killed by a reboot: they are not system services), stale daemon PID file
  * disk/quota full                -> PostgreSQL PANIC and crash-restart
  * PostgreSQL restarted under a running daemon -> every worker keeps a dead DB session
                                      (PendingRollbackError), nothing advances anymore
  * active processes without a RabbitMQ task     -> zombies after the next daemon restart
  * more active processes than worker slots (workers x daemon.worker_process_slots) -> the extra ones are never
                                      loaded; when the waiting workflows fill every slot, their children can never run
                                      (deadlock). `verdi daemon restart` comes back with daemon.default_workers (1)
  * a worker frozen on a half-open SSH connection -> RPC timeouts for all its processes
  * processes paused only inside the worker (DB says not paused, aiida-core #6569)
  * SSH key in OPENSSH format / expired SSH certificate -> paramiko cannot authenticate
"""
from __future__ import annotations

import concurrent.futures as cf
import datetime as dt
import glob
import math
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

from .fmt import fmt_duration, inline_code, key, rule, style, width, wrap

ACTIVE = ['created', 'waiting', 'running']
TRANSIENT_CALC_STATES = {'uploading', 'submitting', 'retrieving', 'stashing', 'unstashing', 'parsing'}

# ----------------------------------------------------------------------------------------------------------------------
# output helpers
#
# Each check prints one line per finding: a mark and a short title. The details (why, consequences, evidence) and
# the pks go on indented lines below, shown for WARN/FAIL and, with -v, for everything. The diagnosis at the end
# repeats the WARN/FAIL titles and lists the steps (`act`), each with its commands on lines of their own.

MARKS = {'OK': ('✓', 'green'), 'INFO': ('·', 'dim'), 'WARN': ('!', 'yellow'), 'FAIL': ('✗', 'red')}
FINDINGS: list[tuple[str, str]] = []  # (level, title) of every WARN/FAIL
ACTIONS: dict[int, list[tuple[str, tuple[str, ...], str | None]]] = defaultdict(list)  # priority -> steps
NOTES: list[str] = []  # printed at the end of the diagnosis; they do not change the exit code
_COLOR: bool | None = None  # None: colors only on a terminal
_DEBUG = False
_VERBOSE = False
DETAIL = ' ' * 6  # indentation of the details under a finding
STEP = ' ' * 10  # indentation of the commands under a step of the diagnosis


def echo(text: str = '') -> None:
    click.echo(text, color=_COLOR)


def echo_wrapped(text: str, first: str, rest: str) -> None:
    for line in wrap(text, first, rest):
        echo(line)


def say(level: str, title: str, *details: str, pks=None, verbose: bool = False) -> None:
    """Print a finding: the mark and ``title``, then the ``details`` and ``pks`` (for WARN/FAIL, or with -v).

    ``verbose`` findings are background information, printed only with -v. `code` spans are shown as commands.
    """
    if level in ('WARN', 'FAIL'):
        FINDINGS.append((level, title))
    elif verbose and not _VERBOSE:
        return
    mark, color = MARKS[level]
    bold = ('bold',) if level in ('WARN', 'FAIL') else ()
    echo_wrapped(inline_code(title, *bold), f'  {style(mark, color, "bold")} ', '    ')
    if level in ('WARN', 'FAIL') or _VERBOSE:
        for detail in details:
            if detail:
                echo_wrapped(inline_code(detail, 'dim'), DETAIL, DETAIL)
        if pks:
            echo(DETAIL + style(pk_line(pks, width() - len(DETAIL)), 'dim'))


def act(priority: int, title: str, *cmds: str, note: str | None = None) -> None:
    """Queue a step of the diagnosis; lower priority number = do it first.

    ``cmds`` are shell commands, printed on lines of their own (never wrapped, so they can be copied), each
    optionally followed by '  # comment'. ``note`` is a gray line below them.
    """
    if all(step[0] != title for step in ACTIONS[priority]):
        ACTIONS[priority].append((title, cmds, note))


def command_lines(cmds) -> list[str]:
    """'$ cmd   # comment' lines, with the comments of the step aligned when the commands are short."""
    parts = [(cmd.split('  # ', 1) + [''])[:2] for cmd in cmds]
    pad = max((len(cmd) for cmd, comment in parts if comment), default=0)
    pad = pad if pad <= 48 else 0
    lines = []
    for cmd, comment in parts:
        line = style('$ ', 'dim') + style(cmd, 'cyan')
        if comment:
            line += ' ' * (max(pad - len(cmd), 0) + 2) + style(f'# {comment}', 'dim')
        lines.append(line)
    return lines


def section(title: str) -> None:
    echo()
    echo(rule(title))


def guarded(name: str, func, *args, default=None):
    """Run one check; if it crashes, report it and go on with the others."""
    try:
        return func(*args)
    except Exception as exc:
        if _DEBUG:
            raise
        say('FAIL', f'the {name} check crashed', f'{exc!r}'[:300], 're-run with `--debug` for the traceback')
        return default


def age(seconds: float) -> str:
    return fmt_duration(abs(seconds))


def stamp(epoch: float | None, short: bool = False) -> str:
    """Local time of ``epoch``; ``short`` (for the titles) drops the year and the seconds."""
    if epoch is None:
        return '?'
    return dt.datetime.fromtimestamp(epoch).strftime('%m-%d %H:%M' if short else '%Y-%m-%d %H:%M:%S')


def short_pks(pks, n: int = 40) -> str:
    pks = sorted(pks)
    text = ' '.join(map(str, pks[:n]))
    return text + (f' … (+{len(pks) - n})' if len(pks) > n else '')


def pk_line(pks, columns: int) -> str:
    """'pks 1 2 3 … (+N)': as many pks as fit in ``columns``."""
    pks = sorted(pks)
    text = 'pks'
    for i, pk in enumerate(pks):
        left = len(pks) - i - 1
        if len(text) + 1 + len(str(pk)) + (len(f' … (+{left})') if left else 0) > columns:
            return text + f' … (+{len(pks) - i})'
        text += f' {pk}'
    return text


def by_type_text(counter: Counter) -> str:
    return ' · '.join(f'{n} {name}' for name, n in counter.most_common())


def tilde(path: str) -> str:
    home = os.path.expanduser('~')
    return '~' + path[len(home):] if path.startswith(home + os.sep) else path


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


def how_it_stopped(logfile: str, boot: float | None, clean: str, failed: str) -> tuple[str, str, str]:
    """(kind, short sentence, detail) on how a service that is not running ended, read from the tail of its log.

    kind is 'reboot', 'clean', 'failed', 'died' or 'unknown'.
    """
    stamped = [(t, line) for line in tail_lines(logfile, 0.25) if (t := line_epoch(line)) is not None]
    if not stamped:
        return 'unknown', 'stopped, reason unknown', f'no timestamped line in {logfile}'
    last_t, last_line = stamped[-1]
    recent = [line for _, line in stamped[-15:]]
    i_failed = max((i for i, line in enumerate(recent) if re.search(failed, line)), default=-1)
    i_clean = max((i for i, line in enumerate(recent) if re.search(clean, line)), default=-1)
    rebooted = boot is not None and last_t < boot
    if i_failed > i_clean:
        return 'failed', 'it FAILED', recent[i_failed].strip()[:220]
    if i_clean >= 0:
        return 'clean', f'stopped cleanly at {stamp(last_t, True)}' + (' (before the reboot)' if rebooted else ''), ''
    if rebooted:
        return ('reboot', f'killed by the reboot of {stamp(boot, True)}',
                f'last log line {stamp(last_t)}, no shutdown message')
    return 'died', 'died without a shutdown message', f'last log line: {last_line.strip()[:200]}'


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
        say('INFO', f'postmaster.pid left over from PID {pid} (gone): harmless',
            '`pg_ctl start` prints "another server might be running" and starts anyway', verbose=True)
        return False
    except psutil.Error:
        return False
    if name in ('postgres', 'postmaster'):
        say('WARN', f'postmaster.pid names PID {pid}, a postgres that does not answer',
            'it is starting, stopping or stuck: see its log')
        return False
    if user != psutil.Process().username():
        return False  # postgres refuses only if it can signal the PID, i.e. same user
    say('WARN', f'stale postmaster.pid: PID {pid} is now another of your processes ({name})',
        'postgres will REFUSE to start ("lock file already exists") until the file is removed')
    return True


def diagnose_pg_down(result: dict, port: int, pg_data: str | None, pg_log: str | None, repo: str | None,
                     boot: float | None) -> None:
    datadir, how = find_pg_datadir(port, pg_data, repo)
    if datadir is None:
        say('INFO', 'PostgreSQL data directory not found (`--pg-data PATH` tells why PostgreSQL stopped)')
        result['start'] = ['pg_ctl -D <datadir> -l <datadir>/logfile start']
        return
    result['datadir'] = datadir
    say('INFO', f'no postmaster running · data directory {tilde(datadir)}', how)
    blocking = check_stale_postmaster_pid(datadir)
    logfile = pg_logfile(datadir, pg_log, None)
    if logfile:
        kind, short, detail = how_it_stopped(logfile, boot, PG_CLEAN, PG_FAILED)
        result['stopped'] = kind
        say('FAIL' if kind == 'failed' else 'INFO', f'PostgreSQL {short}', detail, f'log: {tilde(logfile)}')
        if kind == 'failed' and re.search(PG_PATTERNS['disk full'], detail):
            act(10, 'Make room on the disk first: PostgreSQL stopped because the disk/quota was full',
                'quota -s', note='see "Disk space and quota"')
    else:
        say('INFO', f'no PostgreSQL log found in {tilde(datadir)} (`--pg-log PATH`)')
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
            say('FAIL', f'PostgreSQL @ {host}:{port} does not answer queries', f'{exc!r}'[:400])
            act(12, 'Find out why PostgreSQL does not answer: read the end of its log')
    else:
        result['down'] = True
        say('FAIL', f'PostgreSQL NOT reachable at {host}:{port} ({reason})',
            'no verdi command, notebook or daemon worker can work')

    if not is_local(host):
        say('INFO', 'remote PostgreSQL: local checks skipped')
        return result
    proc, datadir, fd_log = find_postmaster(port)
    if proc is None:
        if result['down']:
            diagnose_pg_down(result, port, pg_data, pg_log, repo, boot)
        else:
            say('INFO', 'no postmaster of this user (system-managed PostgreSQL?): restart check skipped')
        return result
    result['datadir'] = datadir
    if result['down']:
        say('FAIL', f'postmaster {proc.pid} is running but refuses connections on port {port}',
            'it is starting, recovering or shutting down: see its log', f'data directory {tilde(datadir)}')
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
        say('WARN', f'PostgreSQL crash-restarted its backends at {stamp(restart, True)}',
            f'postmaster up since {stamp(start)} · data directory {tilde(datadir)}')
    else:
        say('OK', f'postmaster {proc.pid} up since {stamp(start, True)}, no crash-restart since',
            f'data directory {tilde(datadir)}')

    # log scan
    logfile = pg_logfile(datadir, pg_log, fd_log)
    if logfile is None:
        say('INFO', 'PostgreSQL log not found (`--pg-log PATH`)')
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
        say('OK', f'PostgreSQL log clean: no PANIC, disk-full or OOM in {days:g} days', f'log: {tilde(logfile)}')
    for name, lines in hits.items():
        last_ts = time.mktime(time.strptime(lines[-1][:19], '%Y-%m-%d %H:%M:%S'))
        if last_ts < restart:
            say('INFO', f'PostgreSQL log: {name} before the current start ({stamp(restart, True)}), already handled',
                f'{len(lines)} line(s) in {days:g} days; last: {lines[-1][:200]}')
            continue
        if name == 'crash/restart' and last_ts <= restart + 60:
            say('INFO', f'PostgreSQL recovered at its start ({stamp(restart, True)}) from an unclean stop',
                'reboot, kill or crash: already handled', f'last: {lines[-1][:160]}')
            continue
        say('FAIL' if name in ('disk full', 'crash/restart') else 'WARN',
            f'PostgreSQL log: {name}, {len(lines)} line(s) in {days:g} days',
            f'last: {lines[-1][:220]}', f'log: {tilde(logfile)}')
        if name == 'disk full':
            act(10, f'Make sure there is room on the disk now: PostgreSQL ran out of it at {lines[-1][:16]}',
                'quota -s', note='see "Disk space and quota"; do it before restarting anything')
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
    say('FAIL', f'RabbitMQ NOT reachable at {host}:{port} ({reason})',
        'the daemon can neither receive nor run processes; `verdi process` commands that talk to processes fail')
    if not is_local(host):
        return res
    proc, ports = find_rabbit_node()
    if proc is not None:
        if ports and port not in ports:
            say('FAIL', f'RabbitMQ (PID {proc.pid}) listens on {sorted(ports)}, not on {port}',
                'check the broker settings of the profile: `verdi profile show`')
        else:
            say('WARN', f'RabbitMQ (PID {proc.pid}) is running but port {port} is closed',
                f'started {stamp(proc.create_time())}: still booting (re-run in ~30 s) or it failed to open its '
                'listeners (see its log)')
            act(12, 'RabbitMQ runs without listeners: wait ~30 s and re-run `atools doctor`',
                'rabbitmqctl stop  # if it persists', 'rabbitmq-server -detached', note='then read its log')
        return res
    logfile = rabbit_logfile()
    if logfile:
        kind, short, detail = how_it_stopped(logfile, boot, RMQ_CLEAN, RMQ_FAILED)
        res['stopped'] = kind
        say('FAIL' if kind == 'failed' else 'INFO', f'no RabbitMQ node running: {short}', detail,
            f'log: {tilde(logfile)}')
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
        say('INFO', '`quota` not available or failed: quota check skipped')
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
            title = f'quota {tok[0]}: {used / 2**20:.1f} of {soft / 2**20:.1f} GiB ({100 * used / soft:.0f}% of soft)'
            limits = f'soft limit {soft / 2**20:.1f} GiB, hard limit {hard / 2**20:.1f} GiB'
            if used >= 0.98 * hard or used >= soft:
                say('FAIL', title, limits, 'PostgreSQL crashes when it cannot write')
                act(10, f'Free space on {tok[0]} BEFORE anything else: the quota is (almost) full',
                    note='PostgreSQL crashes when it cannot write')
            elif used >= 0.85 * soft:
                say('WARN', title, limits, 'little headroom: PostgreSQL panics when the quota is hit')
                act(15, f'Free some space on {tok[0]}: less than 15% headroom in the quota')
            else:
                say('OK', title, limits)
        if not found:
            say('INFO', 'no user quota reported')

    by_dev: dict[int, list[tuple[str, str]]] = defaultdict(list)
    for label, path in paths.items():
        if path and os.path.exists(path):
            by_dev[os.stat(path).st_dev].append((label, path))
    for entries in by_dev.values():
        usage = shutil.disk_usage(entries[0][1])
        frac = usage.used / usage.total
        labels = ', '.join(label for label, _ in entries)
        title = f'{labels}: {100 * frac:.0f}% used, {usage.free / 2**30:.0f} GiB free'
        say('FAIL' if frac > 0.98 else 'WARN' if frac > 0.95 else 'OK', title,
            ' · '.join(tilde(path) for _, path in entries))
        if frac > 0.98:
            act(10, f'Free space on the filesystem of {labels}')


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
    section('Daemon log signatures')
    if data['last_line'] is None:
        say('INFO', f'daemon log empty or missing ({tilde(data["path"])})')
        return
    say('INFO', f'scanned the last {megabytes:g} MB: {data["first_line"][:16]} → {data["last_line"][:16]}',
        f'log: {tilde(data["path"])}',
        f'a signature is a WARN only if a current worker hit it in the last {recent_h:g} h', verbose=True)
    cutoff = (dt.datetime.now() - dt.timedelta(hours=recent_h)).strftime('%Y-%m-%d %H:%M:%S')
    old = 0
    for name, hits in data['hits'].items():
        pids = sorted({pid for _, pid in hits})
        current = sorted({pid for ts, pid in hits if pid in workers and ts >= cutoff})
        level = 'WARN' if current and name != 'Slurm hiccup' else 'INFO'
        old += not current
        whose = (f'current worker(s) {current}' if current else
                 'workers no longer running' if not set(pids) & set(workers) else f'workers {pids}')
        say(level, f'{name}: {len(hits)} line(s), {hits[0][0][5:16]} → {hits[-1][0][5:16]}',
            LOG_PATTERNS[name][1], f'{whose}; all workers that hit it: {pids}', verbose=not current)
    if old == len(data['hits']):
        say('OK', f'no error signature from the current workers in the last {recent_h:g} h'
            + (f' ({old} older: `-v` to see them)' if old and not _VERBOSE else ''))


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
        say('WARN', 'daemon NOT running', 'no process advances until `verdi daemon start`')
        return {'running': False, 'workers': workers}
    if stale:
        mtime = os.path.getmtime(client.circus_pid_file)
        by_reboot = boot is not None and mtime < boot
        say('WARN', 'daemon NOT running: stale PID file',
            f'{stale}: ' + (f'the reboot of {stamp(boot, True)} killed it (PID file of {stamp(mtime, True)})'
                            if by_reboot else 'the daemon died without cleaning up'),
            '`verdi status` complains about it and `verdi daemon start` removes it; do not kill that PID')
        return {'running': False, 'stale_pid': True, 'killed_by_reboot': by_reboot, 'workers': workers}
    try:
        info = client.get_worker_info(timeout=20)['info']
    except Exception as exc:
        say('FAIL', 'circus (the daemon manager) does not answer', f'{exc!r}')
        act(40, 'Restart the daemon: its manager (circus) does not answer', 'verdi daemon stop',
            f'kill {pid}  # only if the stop hangs (circusd)', 'verdi daemon start')
        return {'running': True, 'workers': workers}

    say('OK', f'daemon running: PID {pid}, {len(info)} worker(s)')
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
        say('INFO', f'worker {wpid}: started {stamp(created, True)}, '
                    + (f'last log line {age(silent)} ago' if last_log else f'no log line yet ({age(silent)})'),
            f'main thread [{chan_txt}] {rate_txt} · I/O in 2 s {io_txt} · DB conns {n_pg} · SSH conns '
            f'{len(ssh_peers)}', verbose=True)

        poisoned = restart is not None and created < restart
        if poisoned:
            workers[wpid]['poisoned'] = True
            say('FAIL', f'worker {wpid} started BEFORE the PostgreSQL restart of {stamp(restart, True)}',
                'its DB session is dead (PendingRollbackError): it will not advance any process'
                + ('' if n_pg else '; it has no DB connection at all'))
        # core.ssh runs every remote command in a `while True: ... time.sleep(0.01)` loop on the event-loop thread:
        # that signature alone only means "busy in an SSH command" (normal during uploads/retrievals).
        in_ssh = chans.get('hrtimer_nanosleep', 0) >= 4 and (rate or 0) > 50
        if in_ssh and (io or 0) < 64 * 1024 and silent > 60 * hung_min:
            # A healthy worker waiting for a slow remote command (e.g. squeue) without logging looks the same: only
            # the RPC ping tells them apart (a frozen worker blocks its event loop, so its processes time out).
            # check_rpc turns the suspicion into 'hung_like' (FAIL, kill step) or clears it.
            workers[wpid]['suspect'] = True
            say('INFO', f'worker {wpid} may be frozen on SSH: the RPC ping below tells',
                f'main thread in the core.ssh exec loop, no I/O and no log line for {age(silent)}; a healthy worker '
                'waiting for a slow remote command looks the same')
        elif in_ssh:
            workers[wpid]['busy'] = True
            say('INFO', f'worker {wpid} is inside a blocking SSH command',
                f'normal while transferring; frozen only if it persists with no I/O and no log line for '
                f'> {hung_min:g} min')
    return {'running': True, 'workers': workers, 'client': client}


# ----------------------------------------------------------------------------------------------------------------------
# 6. RabbitMQ process queue


def check_rabbitmq(profile, daemon: dict, n_active: int | None) -> dict:
    section('RabbitMQ process queue')
    env = dict(os.environ, PATH=env_path())
    ctl = shutil.which('rabbitmqctl', path=env['PATH'])
    res = {'messages': None}
    if ctl is None:
        say('INFO', '`rabbitmqctl` not found: queue check skipped')
        return res
    queue = f'aiida-{profile.uuid}.process.queue'
    out = run_cmd([ctl, 'list_queues', '-q', 'name', 'messages', 'messages_ready', 'messages_unacknowledged',
                   'consumers'], env=env)
    if out is None:
        say('WARN', '`rabbitmqctl list_queues` failed', 'is RabbitMQ running? `verdi status`')
        return res
    row = next((line.split() for line in out.splitlines() if line.split()[:1] == [queue]), None)
    if row is None or not all(t.isdigit() for t in row[1:5]):
        say('WARN', 'process queue not found', queue)
        return res
    messages, ready, unacked, consumers = map(int, row[1:5])
    res.update(messages=messages, ready=ready, unacked=unacked, consumers=consumers)
    n_workers = len(daemon.get('workers', {}))
    say('INFO', f'{messages} task(s) in the queue: {unacked} held by workers, {ready} waiting',
        f'{consumers} consumer(s) for {n_workers} worker(s)')
    if daemon.get('running') and consumers != n_workers:
        say('WARN', f'{consumers} queue consumer(s) for {n_workers} worker(s)', 'some worker lost its RabbitMQ channel')
    # ready > 0 (tasks nobody took) is judged in check_slots, which knows how many slots the workers have

    if n_active is None:
        say('INFO', 'active processes unknown (database not checked): task count skipped')
        return res
    missing = n_active - messages
    res['missing'] = missing
    if missing > 0:
        say('FAIL', f'{missing} active process(es) have NO RabbitMQ task',
            f'{n_active} active processes, {messages} task(s)',
            'if a worker still holds them they look fine now, but after any daemon restart they become zombies that '
            'nothing resumes')
    elif missing < 0:
        say('WARN', f'{-missing} more task(s) than active processes', 'duplicates, or tasks of terminated processes')
        act(45, 'Clean the duplicated or stale tasks, with the daemon stopped', 'verdi process repair')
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
            say('INFO', f'worker {pid}: holds {h} task(s), {s} RPC subscriber(s)',
                f'~{max(s - 1, 0)} processes loaded, ~{max(s - 1 - h, 0)} of them without task', verbose=True)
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
        project=['id', 'process_type', 'node_type', 'attributes.process_state', 'attributes.paused'],
    ).all()
    procs = {pk: {'type': (ptype or '?').split(':')[-1], 'state': st, 'paused': bool(pa),
                  'workflow': (ntype or '').startswith('process.workflow.')}
             for pk, ptype, ntype, st, pa in rows}
    last = get_process_state_change_timestamp()
    since = (dt.datetime.now(dt.timezone.utc) - last).total_seconds() if last else None
    progressing = bool(procs) and since is not None and since < 60 * stale_min
    states = Counter(p['state'] for p in procs.values())
    title = (f'{len(procs)} active process(es)'
             + (' (' + ', '.join(f'{n} {st}' for st, n in states.most_common()) + ')' if procs else '')
             + (f' · last state change {age(since)} ago' if last else ''))
    say('OK' if progressing else 'INFO', title + (': the engine is making progress' if progressing else ''),
        f'last state change at {last.astimezone():%Y-%m-%d %H:%M:%S}' if last else '')
    if _VERBOSE:
        for (ptype, st), n in sorted(Counter((p['type'], p['state']) for p in procs.values()).items()):
            color = {'waiting': 'cyan', 'running': 'green'}.get(st, 'dim')
            echo(f'{DETAIL}{n:5d}  {ptype:<40s} {style(st, color)}')
    paused = [pk for pk, p in procs.items() if p['paused']]
    if paused:
        say('WARN', f'{len(paused)} process(es) paused in the DB', pks=paused)
        act(70, 'Resume the paused processes, after fixing the cause', 'verdi process play --all',
            note='or give their pks')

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
    by_state = Counter(f'{cstate or "not submitted"}' + (f'/{sched}' if sched else '')
                       for cstate, sched in ((c['state'], c['sched']) for c in calcs.values()))
    say('INFO', f'{len(calcs)} active CalcJob(s): ' + ', '.join(f'{n} {k}' for k, n in by_state.most_common()),
        'transport state/scheduler state', verbose=True)
    transient = [pk for pk, c in calcs.items() if c['state'] in TRANSIENT_CALC_STATES]
    if transient:
        say('INFO', f'{len(transient)} CalcJob(s) mid-transfer (upload, submit, retrieve, stash or parse)',
            'a full daemon restart while they are mid-transfer is the risky case (aiida-core #7783)', pks=transient)

    now = time.time()
    workers = daemon.get('workers', {})
    if not daemon.get('running') or not workers:
        say('INFO', 'daemon not running: nobody polls the scheduler (staleness check skipped)')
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
            say('FAIL', f'none of the {len(ages)} CalcJobs with the scheduler polled for {age(newest)}',
                f'workers up for {age(now - started)}: no worker is talking to the scheduler')
        elif stale:
            say('WARN', f'{len(stale)}/{len(ages)} CalcJobs not polled for > {stale_min:g} min', pks=stale)
        else:
            not_yet = [pk for pk, (_, raw) in ages.items() if raw > 60 * stale_min]
            say('OK', f'{len(ages) - len(not_yet)}/{len(ages)} CalcJobs with the scheduler polled recently',
                f'{len(not_yet)} not yet polled since the workers started {age(now - started)} ago (fine if the '
                'workers are busy)' if not_yet else '')
    return {'procs': procs, 'calcs': calcs}


# ----------------------------------------------------------------------------------------------------------------------
# 7b. worker slots


def check_slots(profile, daemon: dict, procs: dict, rmq: dict) -> dict:
    """Compare the active processes with the slots of the workers.

    A worker loads at most `daemon.worker_process_slots` processes (the RabbitMQ prefetch); the other tasks wait in
    the queue. A workflow keeps its slot while it waits for its children, so once the waiting workflows fill every
    slot their children can never be loaded and nothing advances (deadlock). `verdi daemon restart` and a plain
    `verdi daemon start` come back with `daemon.default_workers` workers, 1 unless configured.
    """
    from aiida.manage.configuration import get_config

    section('Daemon worker slots')
    config = get_config()
    slots = int(config.get_option('daemon.worker_process_slots', scope=profile.name))
    default = int(config.get_option('daemon.default_workers', scope=profile.name))
    active = procs.get('procs') or {}
    n_active = len(active)
    n_wf = sum(1 for p in active.values() if p.get('workflow') and p['state'] == 'waiting')
    need = math.ceil(n_active / slots) + 1  # one worker of headroom: the workflows keep submitting children
    res = {'slots': slots, 'default_workers': default, 'need': need, 'saturated': False}
    running = bool(daemon.get('running'))
    n_workers = len(daemon.get('workers', {}))
    capacity = n_workers * slots
    target = max(need, n_workers + 1)
    action = (f'Add {target - n_workers} worker(s): no restart needed, safe with CalcJobs mid-transfer',
              f'verdi daemon incr {target - n_workers}  # {target} workers x {slots} slots for {n_active} processes',
              f'verdi config set daemon.default_workers {target}  # so that a restart comes back with as many')
    res['action'] = action
    if not n_active:
        say('OK', 'no active process')
        return res

    if running and n_workers:
        ready = rmq.get('ready')
        unacked = rmq.get('unacked')
        if ready is None:  # rabbitmqctl not available: estimate from the counts
            ready, unacked = max(n_active - capacity, 0), min(n_active, capacity)
        use = n_active / capacity
        say('INFO', f'{n_workers} worker(s) × {slots} slots = {capacity} slots for {n_active} processes ({use:.0%})',
            f'{n_wf} of them workflows waiting for children; {ready} task(s) wait for a slot')
        if ready and unacked >= capacity:
            res['saturated'] = True
            if n_wf >= capacity:
                say('FAIL', f'DEADLOCK: all {capacity} slots taken, {ready} task(s) waiting',
                    f'the {n_wf} workflows waiting for children can fill every slot: then their children are never '
                    'loaded and nothing advances (the RPC ping confirms it if no CalcJob is loaded)')
            else:
                say('WARN', f'all {capacity} slots taken, {ready} task(s) wait in RabbitMQ',
                    'those processes do not advance until a slot frees up; with '
                    f'{n_wf} workflows waiting for children this becomes a deadlock as they submit more')
            act(35, *action)
        elif ready:
            say('WARN', f'{ready} task(s) not picked up with only {unacked}/{capacity} slots taken',
                'some worker is not consuming (lost RabbitMQ channel, or blocked)')
        elif use >= 0.9:
            say('WARN', f'{use:.0%} of the worker slots in use', 'the next children will wait for a free slot')
            act(35, *action)
        else:
            say('OK', f'{capacity - n_active} worker slot(s) free')
    elif not running:
        say('INFO', f'daemon not running: {n_active} active processes need ≥ {need - 1} worker(s) × {slots} slots')

    if default * slots < n_active:
        say('WARN', f'daemon.default_workers = {default}: a restart gives {default * slots} slots for {n_active} '
                    'processes',
            '`verdi daemon restart` (or `verdi daemon start` without a number) starts that many workers')
        if not ACTIONS.get(35):  # otherwise already in the `verdi daemon incr` step
            act(85, f'Keep {max(need, n_workers)} workers after a restart',
                f'verdi config set daemon.default_workers {max(need, n_workers)}')
    else:
        say('OK', f'daemon.default_workers = {default}: a restart gives {default * slots} slots')
    return res


# ----------------------------------------------------------------------------------------------------------------------
# 8. RPC ping of every active process


def check_rpc(procs: dict, timeout: float, rmq: dict, daemon: dict, slots: dict) -> dict:
    import kiwipy
    from aiida.manage import get_manager

    section('RPC ping of the active processes')
    if not procs:
        say('OK', 'nothing to ping')
        return {}
    if daemon.get('running') is False:
        # no worker to answer: every process would look unreachable, whether or not it has its task
        say('INFO', 'daemon not running: ping skipped (no worker could answer)',
            f'{len(procs)} active process(es); their RabbitMQ tasks are checked above. Re-run `atools doctor` once '
            'the daemon is started')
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
        return by_type_text(Counter(procs[pk]['type'] for pk in pks))

    if groups.get('ok'):
        say('OK', f'{len(groups["ok"])} answer and run in a worker', by_type(groups['ok']))
    if groups.get('paused'):
        say('WARN', f'{len(groups["paused"])} paused (DB and worker agree)', pks=groups['paused'])
    if groups.get('hidden-paused'):
        pks = groups['hidden-paused']
        say('FAIL', f'{len(pks)} paused INSIDE the worker, not in the DB (aiida-core #6569)',
            '`verdi process play --all` misses them', pks=pks)
        act(60, 'Resume the processes paused inside the worker (#6569)',
            f'verdi process play {" ".join(map(str, sorted(pks)))}')
    if groups.get('unreachable'):
        pks = groups['unreachable']
        missing = rmq.get('missing')
        if missing is not None and missing <= 0 and not daemon.get('running'):
            # daemon state unknown (its check crashed): the tasks are there, so reviving would only duplicate them
            say('WARN', f'{len(pks)} not loaded by any worker, each with its RabbitMQ task',
                'check the daemon (see "Daemon workers"); do NOT revive them: it would duplicate them', by_type(pks),
                pks=pks)
        elif missing is not None and missing <= 0:
            # every active process has its task: either a busy worker took it and has not loaded the process yet,
            # or the task waits in the queue because every slot is taken
            ready = min(rmq.get('ready') or 0, len(pks))
            why = (f'{ready} of them wait in the queue for a free worker slot (see "Daemon worker slots")'
                   + (', the others were taken by a busy worker that will load them' if ready < len(pks) else '')
                   if ready else 'a busy worker took them and will load them')
            say('WARN', f'{len(pks)} not loaded by any worker yet, each with its RabbitMQ task',
                f'{why}; do NOT revive them: it would duplicate them', by_type(pks), pks=pks)
            loaded = [pk for name in ('ok', 'paused', 'hidden-paused', 'timeout') for pk in groups.get(name, [])]
            starved = [pk for pk in pks if not procs[pk]['workflow']]
            if ready and loaded and starved and all(procs[pk]['workflow'] for pk in loaded):
                say('FAIL', f'DEADLOCK confirmed: {len(starved)} CalcJob(s) cannot get a worker slot',
                    f'the {len(loaded)} loaded processes are all workflows waiting for children', pks=starved)
                if slots.get('action'):
                    act(35, *slots['action'])
        else:
            # `verdi process repair` recreates only the missing tasks; `revive --force` on all the unreachable pks
            # would duplicate the tasks of those that just wait in the queue
            say('FAIL', f'{len(pks)} UNREACHABLE: no worker has them loaded',
                f'{missing} active process(es) have no RabbitMQ task (see "RabbitMQ process queue")' if missing
                else 'RabbitMQ task count unknown', by_type(pks), pks=pks)
            if missing is None:
                act(50, 'Recreate the tasks of the unreachable processes, if they have none',
                    'verdi daemon stop', 'verdi process repair --dry-run  # lists the processes without task',
                    'verdi process repair  # recreates only those', 'verdi daemon start <N>')
            # missing > 0: the repair step is already queued by the synthesis
    workers = daemon.get('workers', {})
    suspects = [pid for pid, w in workers.items() if w.get('suspect')]
    for pid in suspects:
        workers[pid]['suspect_checked'] = True
    if suspects and not groups.get('timeout'):
        # a frozen worker cannot answer for any of its processes
        say('OK', f'worker(s) {", ".join(map(str, suspects))} not frozen: all their processes answer',
            'they were only waiting for a remote command')
    if groups.get('timeout'):
        pks = groups['timeout']
        if suspects:
            for pid in suspects:
                workers[pid]['hung_like'] = True
            say('FAIL', f'worker(s) {", ".join(map(str, suspects))} FROZEN on SSH: {len(pks)} process(es) did not '
                        f'answer within {timeout:g} s',
                'main thread spinning in the core.ssh exec loop, no I/O and no log line: a half-open SSH connection',
                pks=pks)
        else:
            say('WARN', f'{len(pks)} did not answer within {timeout:g} s',
                'their worker is busy in blocking SSH transfers (core.ssh blocks the event loop: normal after a '
                'restart or with many uploads/retrievals); a problem only if it persists: re-run in 10-15 min',
                pks=pks)
    for name in [k for k in groups if k.startswith('error')]:
        say('WARN', f'{len(groups[name])} RPC {name}', pks=groups[name])
    try:
        get_manager().reset_broker()  # close the communicator thread so the command exits cleanly
    except Exception:
        pass
    return groups


def unconfirmed_suspects(daemon: dict) -> None:
    """With --no-rpc, a worker that may be frozen on SSH cannot be confirmed: say so instead of suggesting a kill."""
    suspects = [pid for pid, w in daemon.get('workers', {}).items() if w.get('suspect')]
    if not suspects:
        return
    ids = ', '.join(map(str, suspects))
    section('RPC ping of the active processes')
    say('WARN', f'worker(s) {ids} may be frozen on SSH: not confirmed, RPC ping skipped',
        'only the RPC ping tells a frozen worker from one waiting for a slow remote command')
    act(30, f'Check whether worker(s) {ids} are frozen, with the RPC ping', 'atools doctor  # without --no-rpc')


# ----------------------------------------------------------------------------------------------------------------------
# 9. SSH credentials and (optionally) the remote scheduler


def check_key(path: str, transport_type: str) -> None:
    if not os.path.isfile(path):
        say('FAIL', f'SSH key {tilde(path)} does not exist', 'it is the key_filename of the computer')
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
            say('OK', f'paramiko can load {tilde(path)} ({header.strip("-")})')
        else:
            say('FAIL', f'paramiko CANNOT load {tilde(path)} ({header.strip("-")})', '; '.join(errors)[:200])
            if 'OPENSSH' in header:
                act(20, 'Convert the SSH key to PEM for paramiko (empty passphrase)',
                    f'ssh-keygen -p -m PEM -f {path}', 'verdi computer test <computer>')
    cert = path + '-cert.pub'
    if os.path.isfile(cert):
        out = run_cmd(['ssh-keygen', '-L', '-f', cert], timeout=20) or ''
        m = re.search(r'Valid: from (\S+) to (\S+)', out)
        if m and m.group(2) != 'forever':
            expiry = dt.datetime.fromisoformat(m.group(2))
            left = (expiry - dt.datetime.now()).total_seconds()
            if left < 0:
                say('FAIL', f'SSH certificate EXPIRED at {expiry:%m-%d %H:%M} ({age(left)} ago)', tilde(cert))
                act(20, 'Renew the SSH certificate', 'verdi process play --all  # after the renewal',
                    note='convert the new key to PEM if paramiko cannot load it')
            else:
                say('WARN' if left < 7200 else 'OK', f'SSH certificate valid until {expiry:%m-%d %H:%M} '
                    f'({age(left)} left)', tilde(cert))
                if left < 7200:
                    act(25, 'Renew the SSH certificate: it expires in less than 2 h',
                        note='otherwise the transport tasks fail and the CalcJobs get paused')
                elif left < 86400:
                    # short-lived certificates (e.g. 12 h) would always be WARN: a reminder, not a finding
                    NOTES.append(f'the SSH certificate {os.path.basename(cert)} expires {expiry:%m-%d %H:%M} '
                                 f'(in {age(left)}): renew it before then, or the transport tasks fail and the '
                                 'CalcJobs get paused (`verdi process play --all` after the renewal)')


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
        say('OK', 'no active CalcJob: nothing to check')
        return
    user = orm.User.collection.get_default()
    for label, pks in by_comp.items():
        computer = orm.load_computer(label)
        authinfo = computer.get_authinfo(user)
        params = authinfo.get_auth_params()
        say('INFO', f'{label}: {len(pks)} active CalcJob(s) · {computer.transport_type} → '
                    f'{params.get("username")}@{computer.hostname}')
        if params.get('key_filename'):
            check_key(os.path.expanduser(params['key_filename']), computer.transport_type)
        if not do_remote:
            continue
        job_ids = sorted({str(calcs[pk]['job_id']) for pk in pks if calcs[pk]['job_id']})
        if not job_ids:
            continue
        jobs, error = remote_query(computer.pk, job_ids, timeout)
        if error:
            say('FAIL', f'{label}: the transport/scheduler query failed', error[:300])
            act(20, f'Find out why AiiDA cannot reach {label}', f'verdi computer test {label}')
            continue
        states = Counter(str(getattr(j.job_state, 'value', j.job_state)) for j in jobs.values())
        gone = [pk for pk in pks if str(calcs[pk]['job_id']) not in jobs and calcs[pk]['state'] == 'withscheduler']
        say('OK', f'{label}: the scheduler knows {len(jobs)}/{len(job_ids)} job(s)', by_type_text(states))
        if gone:
            say('WARN', f'{len(gone)} CalcJob(s) already finished on {label}, still `withscheduler` in AiiDA',
                'AiiDA retrieves them once a healthy worker polls', pks=gone)


# ----------------------------------------------------------------------------------------------------------------------
# 10. synthesis


def synthesize(pg: dict, broker: dict, daemon: dict, rmq: dict, procs: dict, rpc: dict, slots: dict,
               boot: float | None) -> int:
    """Print the diagnosis and the ordered list of actions; return the exit code (0 ok, 1 warnings, 2 failures)."""
    workers = daemon.get('workers', {})
    poisoned = [pid for pid, w in workers.items() if w.get('poisoned')]
    hung = [pid for pid, w in workers.items() if w.get('hung_like')]
    transient = [pk for pk, c in procs.get('calcs', {}).items() if c['state'] in TRANSIENT_CALC_STATES]
    # restart with as many workers as now, or as the active processes need if that is more
    n_start = str(max(len(workers), slots.get('need') or 0)) if workers or slots.get('need') else '<N>'
    start_cmd = f'verdi daemon start {n_start}' + ('  # also removes the stale PID file' if daemon.get('stale_pid')
                                                   else '')
    repair_dry = 'verdi process repair --dry-run  # lists the processes without task'
    missing_tasks = (rmq.get('missing') or 0) > 0 and not poisoned

    start = (pg.get('start') or []) + (broker.get('start') or [])
    if start:
        env = conda_env_name()
        act(11, 'Start the services: they are not system services, nothing restarts them after a reboot',
            *([f'conda activate {env}  # where pg_ctl and rabbitmq-server are'] if env else []), *start)
    if pg.get('down') or broker.get('down'):
        if daemon.get('running'):
            act(13, 'Once the services answer, check again: the daemon is running without them', 'atools doctor',
                note='workers started before PostgreSQL came back must be replaced: it will say how')
        else:
            act(13, 'Once the services answer, check again BEFORE starting the daemon',
                'atools doctor  # checks the active processes and their RabbitMQ tasks', start_cmd)
    elif missing_tasks:
        act(40, 'Recreate the missing RabbitMQ tasks, with the daemon stopped',
            *(['verdi daemon stop'] if daemon.get('running') else []), repair_dry, 'verdi process repair', start_cmd)
    elif procs.get('procs') and not daemon.get('running'):
        act(40, 'Start the daemon', repair_dry, start_cmd)
    elif daemon.get('stale_pid'):
        act(40, 'Start the daemon when you need it', start_cmd)

    if poisoned:
        pids = ' '.join(map(str, poisoned))
        restart = ('verdi daemon stop', repair_dry,
                   'verdi process repair  # recreates them (close notebooks, or answer y to drop their DB connections)',
                   f'verdi daemon start {n_start}')
        if len(poisoned) == len(workers):
            act(40, 'Restart the daemon: all its workers lost PostgreSQL', *restart)
        else:
            act(40, f'Replace the worker(s) that lost PostgreSQL: {pids}', f'kill -KILL {pids}  # circus respawns them',
                note='or restart the whole daemon: `verdi daemon stop`, `verdi process repair`, '
                     f'`verdi daemon start {n_start}`')
        if transient:
            act(41, f'After the restart, check the {len(transient)} CalcJob(s) that were mid-transfer (#7783)',
                note=f'their worker cannot finish them anyway: {short_pks(transient, 10)}')

    if hung:
        pids = ' '.join(map(str, hung))
        act(30, f'Kill the worker(s) frozen on SSH: {pids}', f'kill -KILL {pids}  # SIGTERM is ignored',
            note='circus respawns them and RabbitMQ requeues their tasks: no full restart needed. Check first that '
                 'their CalcJobs are not mid-transfer (#7783)')
    elif workers and (rpc.get('timeout') or (rpc.get('unreachable') and not slots.get('saturated')
                                             and rmq.get('missing') is not None and rmq['missing'] <= 0)):
        act(80, 'Workers are busy, not frozen: do NOT kill or restart them', 'atools doctor  # again in 10-15 min',
            note=f'{len(transient)} CalcJob(s) are mid-transfer (#7783)' if transient else None)

    act(90, 'Check again after each step', 'atools doctor')

    section('Diagnosis')
    killed = [name for name, res in (('PostgreSQL', pg), ('RabbitMQ', broker)) if res.get('stopped') == 'reboot']
    killed += ['the daemon'] if daemon.get('killed_by_reboot') else []
    if killed:
        names = ', '.join(killed[:-1]) + ' and ' + killed[-1] if len(killed) > 1 else killed[0]
        echo_wrapped(f'the reboot of {stamp(boot, True)} killed {names}', key('cause'), INDENT_KEY)
    findings = [f for f in FINDINGS if f[0] == 'FAIL'] + [f for f in FINDINGS if f[0] == 'WARN']
    n_fail = sum(1 for lvl, _ in findings if lvl == 'FAIL')
    if not findings:
        echo_wrapped(inline_code('nothing wrong found. If processes still do not move, they may just be queued on '
                                 'the cluster: `atools doctor --remote`'),
                     key('found') + style('✓', 'green', 'bold') + ' ', INDENT_KEY + '  ')
        print_notes()
        return 0
    n_warn = len(findings) - n_fail
    echo(key('found') + style(plural(n_fail, 'failure'), *(('red', 'bold') if n_fail else ('dim',))) + ' · '
         + style(plural(n_warn, 'warning'), *(('yellow', 'bold') if n_warn else ('dim',))))
    for lvl, title in findings:
        mark, color = MARKS[lvl]
        echo_wrapped(inline_code(title), INDENT_KEY + style(mark, color, 'bold') + ' ', INDENT_KEY + '  ')

    echo()
    echo('    ' + style('What to do, in order', 'bold'))
    n = 0
    for prio in sorted(ACTIONS):
        for title, cmds, note in ACTIONS[prio]:
            n += 1
            echo_wrapped(inline_code(title), f'    {n:2d}. ', ' ' * 8)
            for line in command_lines(cmds):
                echo(STEP + line)
            if note:
                echo_wrapped(inline_code(note, 'dim'), STEP, STEP)
    print_notes()
    return 2 if n_fail else 1


INDENT_KEY = ' ' * 15  # width of key('...'): the continuation lines of a field of the diagnosis


def plural(n: int, word: str) -> str:
    return f'{n} {word}' + ('' if n == 1 else 's')


def print_notes() -> None:
    for i, note in enumerate(NOTES):
        if i == 0:
            echo()
        echo_wrapped(inline_code(note), key('note') if i == 0 else INDENT_KEY, INDENT_KEY)


# ----------------------------------------------------------------------------------------------------------------------


def run(profile_name: str | None = None, *, log_mb: float = 40, days: float = 7, recent_h: float = 48,
        stale_min: float = 30, rpc_timeout: float = 20, hung_min: float = 15, no_rpc: bool = False,
        remote: bool = False, remote_timeout: float = 90, pg_data: str | None = None, pg_log: str | None = None,
        color: bool | None = None, debug: bool = False, verbose: bool = False) -> int:
    """Run all the checks and print the report; return the exit code (0 ok, 1 warnings, 2 failures)."""
    global _COLOR, _DEBUG, _VERBOSE
    _COLOR, _DEBUG, _VERBOSE = color, debug, verbose
    FINDINGS.clear()
    ACTIONS.clear()
    NOTES.clear()

    from aiida import load_profile
    from aiida.engine.daemon.client import get_daemon_client

    profile = load_profile(profile_name, allow_switch=True)  # reads the config only: works with PostgreSQL down
    boot = boot_epoch()
    echo(style(f'AiiDA doctor · profile {profile.name} · {dt.datetime.now():%Y-%m-%d %H:%M:%S}', 'bold'))
    echo(style(socket.gethostname().split('.')[0]
               + (f' · up since {stamp(boot, True)} ({age(time.time() - boot)})' if boot else '')
               + ' · read-only' + ('' if verbose else ' · -v for the details'), 'dim'))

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
    rmq, rpc, slots = {}, {}, {}
    if not broker.get('ok'):
        section('RabbitMQ process queue')
        say('INFO', 'skipped: RabbitMQ does not answer')
    else:
        rmq = guarded('RabbitMQ queue', check_rabbitmq, profile, daemon, n_active, default={})
    if pg.get('ok'):
        slots = guarded('worker slots', check_slots, profile, daemon, procs, rmq, default={})
    if broker.get('ok') and pg.get('ok') and not no_rpc:
        rpc = guarded('RPC', check_rpc, procs['procs'], rpc_timeout, rmq, daemon, slots, default={})
    elif no_rpc:
        unconfirmed_suspects(daemon)
    if pg.get('ok'):
        guarded('SSH/remote', check_remote, procs['calcs'], remote, remote_timeout)
    guarded('daemon log', report_daemon_log, log, log_mb, recent_h, daemon.get('workers', {}))
    return synthesize(pg, broker, daemon, rmq, procs, rpc, slots, boot)
