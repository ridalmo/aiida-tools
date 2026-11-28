"""`atools monitor`: the top-level ("parent") AiiDA processes, what they are doing and what they are waiting for.

A parent is a process that was not launched by another process: a PwBandsWorkChain is a parent, while the
PwBaseWorkChains it calls are not; a PwBaseWorkChain submitted on its own is a parent too.
"""
from __future__ import annotations

import copy
import datetime
import os
import shutil
import sys
import time
from collections import Counter
from importlib import resources
from pathlib import Path

import click
import yaml

from .progress import Inspector, load_phases

CONFIG_PATH = Path(os.environ.get('XDG_CONFIG_HOME') or Path.home() / '.config') / 'atools' / 'monitor.yaml'
DEFAULTS = {
    'profile': None,
    'scope': {'mode': 'all', 'groups': [], 'days': None},
    'include_calcjobs': False,
    'show_terminated': False,
    'view': 'compact',
    'stages': True,
    'watch': None,
    'phases': {},
}
ACTIVE_STATES = ['created', 'waiting', 'running']
TERMINATED_STATES = ['finished', 'excepted', 'killed']
ROUTINE_STATUS = ('Waiting for child processes', 'Monitoring scheduler')
MAX_CHILDREN_COMPACT = 6  # direct children listed in the compact view
STALE_CHECK_SECONDS = 3600  # warn if the scheduler was not polled for longer than this
BAR_WIDTH = 20

# --------------------------------------------------------------------------------------- config


def config_template() -> str:
    return (resources.files(__package__) / 'data' / 'monitor.yaml').read_text()


def load_config(path: Path | None, *, profile, groups, all_processes, days, tree, terminated, watch,
                stages=None) -> dict:
    """Merge the defaults, the YAML file and the command line options (in this order of priority)."""
    cfg = copy.deepcopy(DEFAULTS)
    if path is None and CONFIG_PATH.exists():
        path = CONFIG_PATH
    if path is not None:
        data = yaml.safe_load(path.read_text()) or {}
        cfg['scope'].update(data.pop('scope', None) or {})
        cfg.update(data)
        cfg['phases'] = cfg['phases'] or {}

    if profile:
        cfg['profile'] = profile
    if groups:
        cfg['scope'].update(mode='groups', groups=list(groups))
    if all_processes:
        cfg['scope']['mode'] = 'all'
    if days is not None:
        cfg['scope']['days'] = days
    if tree is not None:
        cfg['view'] = 'tree' if tree else 'compact'
    if terminated:
        cfg['show_terminated'] = True
    if watch is not None:
        cfg['watch'] = watch
    if stages is not None:
        cfg['stages'] = stages

    scope = cfg['scope']
    if scope['mode'] not in ('all', 'groups'):
        raise click.ClickException(f"scope.mode must be 'all' or 'groups', not {scope['mode']!r} ({path})")
    if scope['mode'] == 'groups' and not scope['groups']:
        raise click.ClickException("scope.mode is 'groups' but no group is given (scope.groups or -g)")
    if cfg['view'] not in ('compact', 'tree'):
        raise click.ClickException(f"view must be 'compact' or 'tree', not {cfg['view']!r} ({path})")
    return cfg


# ----------------------------------------------------------------------------------- formatting

_COLORS = {'red', 'green', 'yellow', 'blue', 'magenta', 'cyan'}


def style(text, *styles: str) -> str:
    color = next((s for s in styles if s in _COLORS), None)
    # None (not False) for unused attributes: dim=False would emit "normal intensity", cancelling bold
    return click.style(str(text), fg=color, bold=True if 'bold' in styles else None, dim=True if 'dim' in styles else None)


def key(label: str = '') -> str:
    """Indented, aligned field name of a parent block, e.g. '    doing    : '."""
    return '    ' + (style(f'{label:<8} : ', 'dim') if label else ' ' * 11)


def fmt_duration(seconds: float | None) -> str:
    if seconds is None:
        return '?'
    s = int(max(seconds, 0))
    d, s = divmod(s, 86400)
    h, s = divmod(s, 3600)
    m, s = divmod(s, 60)
    if d:
        return f'{d}d {h:02d}h'
    if h:
        return f'{h}h{m:02d}m'
    if m:
        return f'{m}m{s:02d}s'
    return f'{s}s'


def since(dt: datetime.datetime | None, now: datetime.datetime) -> float | None:
    if dt is None:
        return None
    if dt.tzinfo is None:  # scheduler times (e.g. SLURM) are stored as naive local times
        dt = dt.astimezone()
    return (now - dt).total_seconds()


def shorten(text: str, width: int) -> str:
    text = ' '.join(str(text).split())
    return text if len(text) <= width else text[: width - 1] + '…'


def progress_bar(fraction: float) -> str:
    filled = round(fraction * BAR_WIDTH)
    return style('█' * filled, 'green') + style('░' * (BAR_WIDTH - filled), 'dim') + f' {round(fraction * 100):3d}%'


# ------------------------------------------------------------------------------------ selection


def _query_ids(node_cls, filters: dict, groups: list[str] | None, called_only: bool = False) -> set[int]:
    """Pks of the processes matching ``filters`` (in ``groups``, if given); with ``called_only`` only those having a caller."""
    from aiida import orm
    from aiida.common.links import LinkType

    qb = orm.QueryBuilder()
    if groups is not None:
        qb.append(orm.Group, filters={'label': {'in': groups}}, tag='group')
        qb.append(node_cls, with_group='group', filters=filters, tag='node', project='id')
    else:
        qb.append(node_cls, filters=filters, tag='node', project='id')
    if called_only:
        call_links = [LinkType.CALL_CALC.value, LinkType.CALL_WORK.value]
        qb.append(orm.WorkflowNode, with_outgoing='node', edge_filters={'type': {'in': call_links}})
    return set(qb.all(flat=True))


def find_parents(cfg: dict, states: list[str], now: datetime.datetime) -> list:
    """Top-level processes in one of ``states`` within the configured scope, oldest first."""
    from aiida import orm

    node_cls = orm.ProcessNode if cfg['include_calcjobs'] else orm.WorkflowNode
    scope = cfg['scope']
    cutoff = now - datetime.timedelta(days=scope['days']) if scope['days'] else None
    filters: dict = {'attributes.process_state': {'in': states}}
    if cutoff is not None:
        filters['ctime'] = {'>=': cutoff}
    groups = scope['groups'] if scope['mode'] == 'groups' else None

    roots = _query_ids(node_cls, filters, groups) - _query_ids(node_cls, filters, groups, called_only=True)

    if groups is not None:
        # A group can also contain sub-processes: climb up to their parent and check that one instead.
        for pk in _query_ids(orm.ProcessNode, {}, groups, called_only=True):
            node = orm.load_node(pk)
            while node.caller is not None:
                node = node.caller
            if (
                isinstance(node, node_cls)
                and node.base.attributes.get('process_state', None) in states
                and (cutoff is None or node.ctime >= cutoff)
            ):
                roots.add(node.pk)

    return [orm.load_node(pk) for pk in sorted(roots)]


def missing_groups(cfg: dict) -> list[str]:
    from aiida import orm

    if cfg['scope']['mode'] != 'groups':
        return []
    wanted = cfg['scope']['groups']
    found = orm.QueryBuilder().append(orm.Group, filters={'label': {'in': wanted}}, project='label').all(flat=True)
    return [label for label in wanted if label not in found]


def service_warnings(profile) -> list[str]:
    """Warning lines if the daemon or RabbitMQ is down, i.e. if no process can advance."""
    from .doctor import stale_daemon_pid, tcp_probe

    lines = []
    try:
        from aiida.engine.daemon.client import get_daemon_client

        pid, stale = stale_daemon_pid(get_daemon_client())  # a PID file alone is not enough: it survives a reboot
    except Exception:
        pid, stale = 0, None  # unknown: say nothing
    if pid is None:
        lines.append('! the daemon is NOT running: processes are not advancing (verdi daemon start)')
    elif stale:
        lines.append(f'! the daemon is NOT running (stale PID file, {stale}: it died, e.g. in a reboot): '
                     'processes are not advancing (atools doctor)')
    broker = profile.process_control_config
    host, port = broker.get('broker_host', '127.0.0.1'), int(broker.get('broker_port', 5672) or 5672)
    reason = tcp_probe(host, port, timeout=2)
    if reason:
        lines.append(f'! RabbitMQ does not answer ({host}:{port}: {reason}): processes are not advancing (atools doctor)')
    return [style(line, 'red', 'bold') for line in lines]


def db_errors() -> tuple[type[Exception], ...]:
    """Exceptions meaning that PostgreSQL is down or the connection dropped (not bugs in the queries)."""
    from aiida.common.exceptions import UnreachableStorage
    from sqlalchemy import exc

    return UnreachableStorage, exc.OperationalError, exc.InterfaceError, exc.PendingRollbackError


def unreachable_report(profile, error: Exception, watch: float | None) -> list[str]:
    from .doctor import tcp_probe

    cfg = profile.storage_config
    host, port = cfg.get('database_hostname', 'localhost'), int(cfg.get('database_port', 5432) or 5432)
    reason = tcp_probe(host, port, timeout=2) or shorten(str(error).splitlines()[0], 160)
    return [
        style(f'AiiDA monitor · profile {profile.name} · {datetime.datetime.now():%Y-%m-%d %H:%M:%S}', 'bold'),
        style(f'! PostgreSQL does not answer ({host}:{port}: {reason}): no process information', 'red', 'bold'),
        *service_warnings(profile),
        '  `atools doctor` says why (e.g. killed by a reboot) and how to restart it'
        + (f' · retrying every {watch:g} s' if watch else ''),
    ]


# ---------------------------------------------------------------------------------- node info


def active_tree(node) -> list:
    """Nested list ``[(child, active_tree(child)), ...]`` of the non-terminated processes called by ``node``."""
    children = sorted((child for child in node.called if not child.is_terminated), key=lambda child: child.pk)
    return [(child, active_tree(child)) for child in children]


def iter_tree(tree: list):
    for node, subtree in tree:
        yield node
        yield from iter_tree(subtree)


def notable_status(node) -> str | None:
    """The process status, unless it is the routine 'waiting for children / monitoring scheduler' one."""
    status = node.process_status
    if status and not status.startswith(ROUTINE_STATUS):
        return status
    return None


def calcjob_status(node, now: datetime.datetime) -> tuple[str, float | None]:
    """Label (QUEUED, RUNNING, UPLOADING, RETRIEVING, ...) of an active CalcJob and for how long it is in that state."""
    from aiida.common.datastructures import CalcJobState
    from aiida.schedulers.datastructures import JobState

    calc_state = node.get_state()
    sched_state = node.get_scheduler_state()
    job = node.get_last_job_info()
    seconds = None
    if calc_state == CalcJobState.WITHSCHEDULER and sched_state is not None:
        label = sched_state.name
        if job is not None and sched_state == JobState.RUNNING:
            seconds = since(job.get('dispatch_time'), now)
            if seconds is None:
                seconds = job.get('wallclock_time_seconds')
        elif job is not None and sched_state in (JobState.QUEUED, JobState.QUEUED_HELD):
            seconds = since(job.get('submission_time'), now)
    elif calc_state is not None:
        label = calc_state.name
    else:
        label = node.process_state.value
    if seconds is None:
        seconds = since(node.ctime, now)
    return label, seconds


def stale_check(node, now: datetime.datetime) -> float | None:
    """Seconds since the last scheduler poll of a CalcJob in the scheduler, if suspiciously long."""
    from aiida.common.datastructures import CalcJobState

    if node.get_state() != CalcJobState.WITHSCHEDULER:
        return None
    seconds = since(node.get_scheduler_lastchecktime(), now)
    return seconds if seconds is not None and seconds > STALE_CHECK_SECONDS else None


def state_label(node) -> str:
    """Colored process state, e.g. 'waiting', 'PAUSED waiting', 'failed [401]'."""
    state = node.process_state.value if node.process_state else '?'
    if state == 'finished':
        text = style('finished', 'green') if node.exit_status == 0 else style(f'failed [{node.exit_status}]', 'red', 'bold')
    elif state in ('excepted', 'killed'):
        text = style(state, 'red', 'bold')
    else:
        text = style(state, {'waiting': 'cyan', 'running': 'green'}.get(state, 'dim'))
    if node.paused:
        text = style('PAUSED', 'magenta', 'bold') + ' ' + text
    return text


def sched_color(label: str) -> str:
    return {'RUNNING': 'green', 'QUEUED': 'yellow', 'QUEUED_HELD': 'yellow'}.get(label, 'magenta')


def headline(node, now: datetime.datetime) -> str:
    """One-line description of a process: pk, type, label, state and timing."""
    from aiida import orm

    parts = [style(f'[{node.pk}]', 'bold') + ' ' + style(node.process_label or node.node_type, 'bold', 'blue')]
    if node.label:
        parts.append(style(f'"{node.label}"', 'dim'))

    if node.is_terminated:
        parts += [state_label(node), f'duration {fmt_duration((node.mtime - node.ctime).total_seconds())}']
        parts.append(style(f'(ended {fmt_duration(since(node.mtime, now))} ago)', 'dim'))
    elif isinstance(node, orm.CalcJobNode):
        label, seconds = calcjob_status(node, now)
        if node.paused:
            parts.append(style('PAUSED', 'magenta', 'bold'))
        parts += [style(label, sched_color(label), 'bold'), f'for {fmt_duration(seconds)}']
        job = node.get_last_job_info()
        if job is not None and job.get('annotation') and label != 'RUNNING':
            parts.append(style(f"({job.get('annotation')})", 'dim'))
        if node.get_job_id():
            parts.append(style(f'job {node.get_job_id()}', 'dim'))
        if node.computer is not None:
            parts.append(style(f'@{node.computer.label}', 'dim'))
        stale = stale_check(node, now)
        if stale is not None:
            parts.append(style(f'! no scheduler check for {fmt_duration(stale)}', 'red', 'bold'))
    else:
        parts += [state_label(node), f'for {fmt_duration(since(node.ctime, now))}']
    return '  '.join(parts)


# ------------------------------------------------------------------------------------- render


def render_tree(tree: list, inspector: Inspector, now: datetime.datetime, lines: list[str], prefix: str = '    ') -> None:
    for i, (node, subtree) in enumerate(tree):
        last = i == len(tree) - 1
        text = headline(node, now)
        position, status = inspector.position(node), notable_status(node)
        if position.description:
            text += '  · ' + position.description + style(f' ({position.step})', 'dim')
        elif position.step:
            text += style(f'  · {position.step}', 'dim')
        if position.progress is not None:
            text += style(f'  {round(position.progress * 100)}%', 'dim')
        if status:
            text += style(f'  · {status}', 'yellow')
        lines.append(prefix + ('└─ ' if last else '├─ ') + text)
        render_tree(subtree, inspector, now, lines, prefix + ('   ' if last else '│  '))


def render_compact(tree: list, now: datetime.datetime, lines: list[str]) -> None:
    from aiida import orm

    for i, (child, _) in enumerate(tree[:MAX_CHILDREN_COMPACT]):
        lines.append(key('waits on' if i == 0 else '') + headline(child, now))
    if len(tree) > MAX_CHILDREN_COMPACT:
        lines.append(key() + style(f'... and {len(tree) - MAX_CHILDREN_COMPACT} more', 'dim'))

    calcjobs = [node for node in iter_tree(tree) if isinstance(node, orm.CalcJobNode)]
    if not calcjobs:
        return
    summary: dict[str, list] = {}
    n_stale = 0
    for calcjob in calcjobs:
        label, seconds = calcjob_status(calcjob, now)
        entry = summary.setdefault(label, [0, 0.0])
        entry[0] += 1
        entry[1] = max(entry[1], seconds or 0.0)
        n_stale += stale_check(calcjob, now) is not None
    text = ', '.join(
        f'{style(label, sched_color(label), "bold")} {count} (max {fmt_duration(longest)})'
        for label, (count, longest) in sorted(summary.items())
    )
    if n_stale:
        text += style(f'  ! {n_stale} without scheduler check for >{fmt_duration(STALE_CHECK_SECONDS)}', 'red', 'bold')
    lines.append(key('calcjobs') + f'{len(calcjobs)} active: {text}')


STAGE_MARKS = {'done': ('✓', 'green'), 'running': ('▶', 'cyan'), 'pending': ('·', None), 'skipped': ('–', None)}
MAX_STAGE_DEPTH = 5


def stage_lines(node, inspector: Inspector, depth: int = 0) -> list[str] | None:
    """The phases of ``node`` with their status, the running one expanded into what its children are doing.

    None if ``node`` has no phases (unknown or transparent WorkChain): then the "doing" line is shown instead.
    """
    stages = inspector.stages(node)
    if stages is None:
        return None
    pad = '  ' * depth
    lines = []
    for stage in stages:
        mark, color = STAGE_MARKS[stage.status]
        text = f'{mark} {stage.name}'
        if stage.status == 'running':
            notes = []
            if len(stage.batch) > 1:
                notes.append(f'{sum(child.is_terminated for child in stage.batch)}/{len(stage.batch)} done')
            elif stage.batch and (progress := inspector.position(stage.batch[0]).progress) is not None:
                notes.append(f'{round(progress * 100)}%')
            if stage.runs > 1:
                notes.append(f'iteration {stage.runs}')
            lines.append(pad + style(text, color, 'bold') + (style('  ' + ' · '.join(notes), 'dim') if notes else ''))
            if depth < MAX_STAGE_DEPTH:
                lines += child_stage_lines(stage.batch, inspector, depth + 1)
        elif stage.status == 'done':
            lines.append(pad + style(text, color) + (style(f'  ({stage.runs} iterations)', 'dim') if stage.runs > 1 else ''))
        else:
            lines.append(pad + style(text + (' (skipped)' if stage.status == 'skipped' else ''), 'dim'))
    return lines


def child_stage_lines(batch: list, inspector: Inspector, depth: int) -> list[str]:
    """One active child: its own stages. Several: what they are doing, grouped (e.g. '3× Relaxation, 1× Initial relaxation')."""
    from aiida import orm

    active = [child for child in batch if not child.is_terminated and isinstance(child, orm.WorkChainNode)]
    if len(active) == 1:
        nested = stage_lines(active[0], inspector, depth)
        if nested is not None:
            return nested
    counts = Counter(' › '.join(inspector.doing(child)) for child in active)
    counts.pop('', None)
    if not counts:
        return []
    text = ', '.join(f'{count}× {what}' if len(active) > 1 else what for what, count in counts.most_common())
    return ['  ' * depth + style('↳ ', 'dim') + text]


def render_parent(node, cfg: dict, inspector: Inspector, now: datetime.datetime, lines: list[str], width: int) -> None:
    lines.append(headline(node, now))
    position = inspector.position(node)
    if position.progress is not None:
        lines.append(key('progress') + progress_bar(position.progress))
    block = stage_lines(node, inspector) if cfg['stages'] else None
    if block:
        lines.append(key('stages') + block[0])
        lines += [key() + line for line in block[1:]]
    elif doing := inspector.doing(node):
        lines.append(key('doing') + style(' › ', 'dim').join(doing))
    status = notable_status(node)
    if status:
        lines.append(key('status') + style(status, 'yellow'))

    report = inspector.report(node)
    report_line = None
    if report is not None:
        when = style(f'({fmt_duration(since(report.time, now))} ago) ', 'dim')
        report_line = key('report') + when + shorten(report.message, max(width - 30, 40))

    tree = active_tree(node)
    if cfg['view'] == 'tree':
        if report_line:
            lines.append(report_line)
        render_tree(tree, inspector, now, lines)
    else:
        render_compact(tree, now, lines)
        if report_line:
            lines.append(report_line)
    lines.append('')


def build_report(cfg: dict, phases: dict) -> list[str]:
    from aiida.common import timezone
    from aiida.manage import get_manager

    now = timezone.now()
    width = shutil.get_terminal_size().columns
    inspector = Inspector(phases)
    scope = cfg['scope']
    where = 'all processes' if scope['mode'] == 'all' else 'groups: ' + ', '.join(scope['groups'])
    if scope['days']:
        where += f" · created in the last {scope['days']:g} days"

    profile = get_manager().get_profile()
    lines = [
        style(f'AiiDA monitor · profile {profile.name} · {now.astimezone():%Y-%m-%d %H:%M:%S}', 'bold'),
        style(where, 'dim'),
    ]
    lines += service_warnings(profile)
    for label in missing_groups(cfg):
        lines.append(style(f'! group not found: {label}', 'red', 'bold'))
    lines.append('')

    parents = find_parents(cfg, ACTIVE_STATES, now)
    for node in parents:
        render_parent(node, cfg, inspector, now, lines, width)
    lines.append(style(f'{len(parents)} active parent processes', 'bold'))

    if cfg['show_terminated']:
        terminated = find_parents(cfg, TERMINATED_STATES, now)
        lines += ['', style(f'── Terminated ({len(terminated)}) ' + '─' * 40, 'bold')]
        for node in terminated:
            text = headline(node, now)
            if node.exit_status and node.exit_message:
                text += '  ' + style(shorten(node.exit_message, 80), 'red')
            lines.append(text)
    return lines


def refresh_session() -> None:
    """End the current read transaction so that the next iteration does not see cached rows."""
    from aiida.manage import get_manager

    try:
        get_manager().get_profile_storage().get_session().rollback()
    except Exception:
        pass


def run(cfg: dict, color: bool | None = None) -> int:
    """Print the report (every ``watch`` seconds, if set); return 1 if the database did not answer, else 0."""
    from aiida import load_profile

    profile = load_profile(cfg['profile'])
    phases = load_phases(cfg['phases'])
    errors = db_errors()
    watch = cfg['watch']
    try:
        while True:
            try:
                text, code = '\n'.join(build_report(cfg, phases)), 0
            except errors as error:  # PostgreSQL down or restarted: say so, and in watch mode keep retrying
                text, code = '\n'.join(unreachable_report(profile, error, watch)), 1
            if watch and sys.stdout.isatty():
                click.clear()
            click.echo(text, color=color)
            if not watch:
                return code
            time.sleep(watch)
            refresh_session()  # also clears a transaction broken by a dropped connection
    except KeyboardInterrupt:
        return 0
