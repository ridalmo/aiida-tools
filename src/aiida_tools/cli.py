"""The `atools` command."""
from __future__ import annotations

from pathlib import Path

import click

from . import __version__


@click.group(context_settings={'help_option_names': ['-h', '--help']})
@click.version_option(__version__, prog_name='atools')
def cli():
    """Command-line helpers for AiiDA."""


@cli.command()
@click.option(
    '-c', '--config', type=click.Path(exists=True, dir_okay=False, path_type=Path),
    help='YAML config file  [default: ~/.config/atools/monitor.yaml, if it exists]',
)
@click.option('-p', '--profile', help='AiiDA profile  [default: the default profile]')
@click.option('-g', '--group', 'groups', multiple=True, metavar='LABEL', help='Only the processes in this group (repeatable).')
@click.option('--all', 'all_processes', is_flag=True, help='All the processes of the profile.')
@click.option('-d', '--days', type=float, help='Only processes created in the last N days (0 = no limit).')
@click.option('--tree/--compact', default=None, help='Full tree of the active sub-processes, or compact summary.')
@click.option('--stages/--no-stages', default=None,
              help='Phases of each level (done, running, pending, skipped), or only the one-line "doing" summary.')
@click.option('--terminated', is_flag=True, help='Also list the terminated parents.')
@click.option('-w', '--watch', type=float, metavar='SEC', help='Refresh every SEC seconds (Ctrl+C to quit).')
@click.option('--no-color', is_flag=True, help='Disable colors.')
def monitor(config, profile, groups, all_processes, days, tree, stages, terminated, watch, no_color):
    """Show the parent processes, what they are doing and what they are waiting for.

    A parent is a process that was not launched by another process. For each one: the progress through
    its outline, its stages (the phases of each level, from the parent down to the active sub-processes,
    marked done/running/pending/skipped), the sub-processes it waits on and how long their CalcJobs have
    been queued or running.

    \b
    Examples:
        atools monitor                       # settings from ~/.config/atools/monitor.yaml
        atools monitor --all -d 7            # all parents created in the last 7 days
        atools monitor -g my-project --tree  # only the parents in a group, full tree
        atools monitor --terminated -w 60    # also terminated parents, refresh every 60 s
    """
    from .monitor import load_config, run

    if groups and all_processes:
        raise click.UsageError('--group and --all cannot be used together.')
    cfg = load_config(
        config, profile=profile, groups=groups, all_processes=all_processes,
        days=days, tree=tree, terminated=terminated, watch=watch, stages=stages,
    )
    click.get_current_context().exit(run(cfg, color=False if no_color else None))


@cli.command()
@click.option('-p', '--profile', help='AiiDA profile  [default: the default profile]')
@click.option('--remote', is_flag=True, help='Also ask the remote scheduler about the jobs (opens an SSH connection).')
@click.option('--no-rpc', is_flag=True, help='Skip the RPC ping of the active processes.')
@click.option('--pg-data', type=click.Path(file_okay=False), metavar='DIR',
              help='PostgreSQL data directory, if it is down and not found next to the file repository or in ~.')
@click.option('--pg-log', type=click.Path(dir_okay=False), metavar='FILE',
              help='PostgreSQL log file  [default: searched in the data directory]')
@click.option('--log-mb', type=float, default=40, show_default=True, help='MB of the daemon log tail to scan.')
@click.option('--days', type=float, default=7, show_default=True, help='How far back to look in the PostgreSQL log.')
@click.option('--recent-h', type=float, default=48, show_default=True,
              help='Daemon-log signatures older than this many hours are only INFO.')
@click.option('--stale-min', type=float, default=30, show_default=True,
              help='A CalcJob with the scheduler not polled for this many minutes is stale.')
@click.option('--rpc-timeout', type=float, default=20, show_default=True, help='Seconds to wait for the RPC answers.')
@click.option('--hung-min', type=float, default=15, show_default=True,
              help='A worker stuck in an SSH command with no I/O and no log line for this long is frozen.')
@click.option('--remote-timeout', type=float, default=90, show_default=True, help='Timeout of the remote query (s).')
@click.option('-v', '--verbose', is_flag=True,
              help='Also the background information (workers, queue, process table, old log signatures) and the '
                   'details of every line, not only of the warnings and failures.')
@click.option('--no-color', is_flag=True, help='Disable colors.')
@click.option('--debug', is_flag=True, help='Do not catch the errors of the single checks (show the traceback).')
@click.pass_context
def doctor(ctx, profile, no_color, **options):
    """Read-only health check of the AiiDA services, daemon and processes, with the commands that fix them.

    It never changes anything. It checks, in order: PostgreSQL and RabbitMQ (running? if not, why: reboot, clean
    stop, crash), disk and quota, the daemon workers (stale PID file, dead DB session after a PostgreSQL restart,
    frozen on a half-open SSH connection), the active processes and their RabbitMQ tasks, the worker slots (more
    active processes than slots, deadlock), an RPC ping of each process, the SSH key/certificate and, with --remote,
    the jobs on the cluster. It ends with the suggested order of operations. Exit code: 0 all fine, 1 warnings,
    2 failures.

    \b
    Examples:
        atools doctor              # local checks + RPC ping of every active process
        atools doctor -v           # also the background information and every detail
        atools doctor --remote     # also ask Slurm about the jobs
        atools doctor --no-rpc     # faster, when there are many active processes
    """
    from .doctor import run

    ctx.exit(run(profile, color=False if no_color else None, **options))


@cli.command('init-config')
@click.option('--force', is_flag=True, help='Overwrite the file if it exists.')
def init_config(force):
    """Write a commented config template to ~/.config/atools/monitor.yaml."""
    from .monitor import CONFIG_PATH, config_template

    if CONFIG_PATH.exists() and not force:
        raise click.ClickException(f'{CONFIG_PATH} already exists (use --force to overwrite it).')
    CONFIG_PATH.parent.mkdir(parents=True, exist_ok=True)
    CONFIG_PATH.write_text(config_template())
    click.echo(f'Config written to {CONFIG_PATH}')
