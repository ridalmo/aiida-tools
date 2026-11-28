<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/aiida-tools-logo-dark.svg">
    <img alt="aiida-tools" src="docs/assets/aiida-tools-logo-light.svg" width="440">
  </picture>
</p>
<p align="center">
  Command-line helpers for <a href="https://www.aiida.net">AiiDA</a>, available as the <code>atools</code> command:<br>
  <code>atools monitor</code> shows what the processes are doing, <code>atools doctor</code> why they are stuck.
</p>
<p align="center">
  <a href="#installation">Installation</a> ·
  <a href="#atools-monitor"><code>atools monitor</code></a> ·
  <a href="#configuration">Configuration</a> ·
  <a href="#phases-of-the-workchains">WorkChain phases</a> ·
  <a href="#atools-doctor"><code>atools doctor</code></a>
</p>
<!-- A screenshot or GIF of `atools monitor` would go well here, e.g. docs/assets/monitor.png -->
 
## Installation
 
In the environment where AiiDA is installed:
 
```bash
pip install git+https://github.com/ridalmo/aiida-tools.git
```
 
or, to change the code:
 
```bash
git clone https://github.com/ridalmo/aiida-tools.git
pip install -e aiida-tools
```
 
> [!TIP]
> With `-e` (editable) changes to the code take effect without reinstalling.
 
## `atools monitor`
 
Lists the *parent* processes, i.e. those not launched by another process (a `PwBandsWorkChain`, but not the
`PwBaseWorkChain`s it calls; a `PwBaseWorkChain` submitted on its own is a parent too), and for each one shows:
 
| Field | What it shows |
| :--- | :--- |
| **progress** | Approximate fraction of the outline completed, including the finished sub-processes of the current phase |
| **stages** | The phases of each level, from the parent down to the active sub-processes (see the example below) |
| **doing** | One-line summary of what it is doing, shown instead of **stages** with `--no-stages` or for WorkChains without phases |
| **waits on** | The sub-processes it is waiting for |
| **calcjobs** | The active CalcJobs of the whole tree, grouped by scheduler state, with the longest queue/run time |
| **report** | The last message of `self.report()` |
 
In **stages**, each phase is ✓ done, ▶ running, · pending or – skipped (e.g. no initial relaxation). The running
phase expands into the phases of its sub-process, and so on down the tree, as long as the WorkChains have phases
(see [Phases of the WorkChains](#phases-of-the-workchains)). When several sub-processes run in parallel, a line
under the phase sums up what they are doing (e.g. `↳ 3× Relaxation, 1× Initial relaxation`).
 
For example, a WorkChain of yours that relaxes the structure and then runs a `DielectricWorkChain`
(aiida-vibroscopy), with its phases in the config as shown [below](#phases-of-the-workchains):
 
```text
stages   : ✓ Relaxation of the input structure
           ▶ Dielectric tensor and Born charges  25%
             ✓ Ground-state SCF
             – NSCF to estimate the critical field (skipped)
             ▶ Zero-field SCFs
               ↳ attempt 2
             · Finite electric-field SCFs
             · Numerical derivatives (Born charges, dielectric tensor)
           · Phonons
```
 
The same position as a **doing** line (`--no-stages`):
 
```text
Dielectric tensor and Born charges › Zero-field SCFs › attempt 2
```
 
> [!WARNING]
> `atools monitor` warns about paused processes, missing groups and CalcJobs whose scheduler state has not been
> checked for more than an hour (usually stuck processes). It also warns when a service is down:
>
> - **daemon stopped**, including a dead daemon whose PID file was left behind, e.g. by a reboot;
> - **RabbitMQ not answering**;
> - **PostgreSQL not answering**: it prints the error instead of a traceback and points to
>   [`atools doctor`](#atools-doctor). With `-w` it keeps retrying until PostgreSQL is back.
 
### Usage
 
```bash
atools monitor                       # settings from ~/.config/atools/monitor.yaml
atools monitor --all -d 7            # all parents created in the last 7 days (-d 0 = no limit)
atools monitor -g my-project --tree  # only the parents in a group, full tree down to the CalcJobs
atools monitor --terminated          # also list the terminated parents
atools monitor --no-stages           # one "doing" line per parent instead of the stages block
atools monitor -w 60                 # refresh every 60 s
atools monitor -h                    # all the options
```
 
### Configuration
 
`atools init-config` writes a commented template to `~/.config/atools/monitor.yaml`, where you set:
 
- which processes to check: all of them, or only some groups, created in the last N days;
- the default view, and whether to show the stages;
- the refresh period.
 
### Phases of the WorkChains
 
The **stages**, **doing** and **progress** lines come from [`src/aiida_tools/data/phases.yaml`](src/aiida_tools/data/phases.yaml),
which maps the outline steps of some WorkChains of `aiida-quantumespresso` and `aiida-vibroscopy` to readable
phases. WorkChains that are not listed are still shown, with the name of their current step.
 
To add your own WorkChains, list them under `phases:` in the config, in outline order, each phase with the steps
that launch its sub-processes. The WorkChain of the example above:
 
```yaml
phases:
  MyPhononWorkChain:
    Relaxation of the input structure: [run_relax]
    Dielectric tensor and Born charges: [run_dielectric]
    Phonons: [run_phonons]
```
 
A phase is done when its sub-processes are, and skipped when the outline went past it without launching
anything. List only the steps that launch sub-processes; alternative steps of the same phase can get their own
description (`step: description`), and `{}` makes a wrapper WorkChain transparent. To tell which step launched
which sub-processes, `atools monitor` reads the `self.report()` messages that the steps write when they submit:
a WorkChain whose launching steps report gets the most accurate stages.
 
## `atools doctor`
 
Read-only health check for when processes look stuck or `verdi` does not work. It prints what is wrong and, at
the end, the commands that fix it, in the order to run them.
 
> [!NOTE]
> `atools doctor` never changes anything: it only reads logs, processes and the database, and suggests commands.
 
| Check | What it looks for |
| :--- | :--- |
| **PostgreSQL and RabbitMQ** | Do they answer? If not, why, from their logs: killed by a reboot (they are not system services), stopped cleanly or crashed. It flags a leftover `postmaster.pid` and gives the exact `pg_ctl` / `rabbitmq-server` commands to restart them. The PostgreSQL data directory is found next to the file repository or in `~` (or pass `--pg-data`) |
| **Disk and quota** | A full quota makes PostgreSQL PANIC |
| **Daemon workers** | A stale PID file left by a dead daemon; workers started before a PostgreSQL restart, which keep a dead DB session forever; workers frozen on a half-open SSH connection |
| **Processes and RabbitMQ tasks** | Active processes without a task, which become zombies after the next daemon restart |
| **RPC ping** | Pings every active process; this also finds processes paused only inside the worker (aiida-core #6569) |
| **SSH** | Whether paramiko can load the SSH key, and when the certificate expires. With `--remote`, it also asks Slurm about the jobs |
 
### Usage
 
```bash
atools doctor              # local checks + RPC ping of every active process
atools doctor --remote     # also ask Slurm about the jobs (opens an SSH connection)
atools doctor --no-rpc     # faster, when there are many active processes
atools doctor -h           # all the options (thresholds, log sizes, --pg-data, --pg-log, --debug)
```
 
> [!TIP]
> Exit code: 0 all fine, 1 warnings, 2 failures, so it can also run from a script. A check that crashes is
> reported as a failure and the others still run (`--debug` shows the traceback).
 
## License
 
MIT, see [LICENSE](LICENSE).
 