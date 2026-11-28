"""Where a WorkChain is in its outline: current step, human-readable phase and approximate progress."""
from __future__ import annotations

import dataclasses
import functools
import re
from collections import Counter
from importlib import resources
from typing import NamedTuple

import yaml

BURST_SECONDS = 300  # a step submits all its children within this time; batches are further apart
REPORT_WINDOW_SECONDS = 60  # a launching step reports within this time of its first submission
REPORT_PREFIX = re.compile(r'^\[\d+\|[^|\]]*\|([^\]]*)\]:\s*')  # '[pk|ProcessLabel|step]: ' added by self.report()


@dataclasses.dataclass
class Phases:
    count: int
    steps: dict[str, tuple[int, str]]  # step -> (phase index, description)
    names: list[str] = dataclasses.field(default_factory=list)  # phase names in outline order


def load_phases(overrides: dict | None = None) -> dict[str, Phases]:
    """Built-in phases of known WorkChains (data/phases.yaml), updated with ``overrides``, keyed by process label."""
    data = yaml.safe_load((resources.files(__package__) / 'data' / 'phases.yaml').read_text())
    data.update(overrides or {})
    registry = {}
    for label, phases in data.items():
        phases = phases or {}
        steps = {}
        for index, (name, entries) in enumerate(phases.items()):
            entries = entries if isinstance(entries, dict) else {step: name for step in entries}
            steps.update({step: (index, description) for step, description in entries.items()})
        registry[label] = Phases(len(phases), steps, list(phases))
    return registry


class Report(NamedTuple):
    time: object
    step: str | None
    message: str


def last_report(node) -> Report | None:
    """Last log message of a node, with the step that emitted it."""
    from aiida import orm

    qb = orm.QueryBuilder().append(orm.Log, filters={'dbnode_id': node.pk}, project=['time', 'message'], tag='log')
    result = qb.order_by({'log': {'time': 'desc'}}).limit(1).first()
    if not result:
        return None
    when, message = result
    match = REPORT_PREFIX.match(message)
    if match is None:
        return Report(when, None, message)
    return Report(when, match.group(1), message[match.end() :])


# ------------------------------------------------------------------------------------- outline


def _first_steps(instruction) -> list[str]:
    """Steps that can run first when entering ``instruction`` (one per branch of an ``if_``)."""
    from plumpy.workchains import _Block, _FunctionCall, _If, _While

    if isinstance(instruction, _FunctionCall):
        return [instruction._fn.__name__]
    if isinstance(instruction, _Block):
        return _first_steps(instruction[0]) if len(instruction) else []
    if isinstance(instruction, _If):
        return [step for conditional in instruction for step in _first_steps(conditional.body)]
    if isinstance(instruction, _While):
        return _first_steps(instruction.body)
    return []


def _all_steps(instruction) -> list[str]:
    """All the steps of an outline in order, every branch included."""
    from plumpy.workchains import _Block, _FunctionCall, _If, _While

    if isinstance(instruction, _FunctionCall):
        return [instruction._fn.__name__]
    if isinstance(instruction, _Block):
        return [step for sub in instruction for step in _all_steps(sub)]
    if isinstance(instruction, _If):
        return [step for conditional in instruction for step in _all_steps(conditional.body)]
    if isinstance(instruction, _While):
        return _all_steps(instruction.body)
    return []


def _candidates(block, info: str) -> list[str]:
    """Steps that a ``stepper_state_info`` string can refer to, e.g. '1:if_(should_run_init_relax)(0:run_init_relax)'.

    The string is saved right before a step runs. When it stops at a conditional (e.g. '1:if_(should_run_init_relax)'),
    the branch was not chosen yet: the step that ran is the first one of one of its branches.
    """
    from plumpy.workchains import _FunctionCall, _If

    position, _, rest = info.partition(':')
    instruction = block[int(position)]
    if isinstance(instruction, _FunctionCall):
        return [instruction._fn.__name__]
    for conditional in instruction if isinstance(instruction, _If) else [instruction]:
        head = str(conditional)
        if rest.startswith(head + '('):
            return _candidates(conditional.body, rest[len(head) + 1 : -1])
    return _first_steps(instruction)


@functools.lru_cache(maxsize=None)
def _outline(process_class):
    return process_class.spec().get_outline()


@functools.lru_cache(maxsize=None)
def _outline_steps(process_class) -> list[str]:
    return _all_steps(_outline(process_class))


def current_step(node, report_step: str | None = None) -> str | None:
    """Step the WorkChain is executing or, while waiting, the step that launched what it waits for."""
    info = node.base.attributes.get('stepper_state_info', None)
    if not info:
        return None
    try:
        candidates = _candidates(_outline(node.process_class), info)
    except Exception:  # class not importable or outline changed since the process was launched
        return None
    if report_step in candidates:
        return report_step
    return candidates[0] if candidates else None


def pretty(step: str | None) -> str | None:
    return step.replace('_', ' ').strip() if step else None


# ------------------------------------------------------------------------------------- children


def batches(node) -> list[list]:
    """Sub-processes (WorkChains and CalcJobs) grouped by the step that launched them, in launch order.

    A step launches its children together and the next step only starts when they are all terminated, so a
    child opens a new batch if every child launched before it had already terminated. The mtime of a terminated
    child is its end time, unless the node was modified later (extras, label...): so a child also opens a new
    batch if all the previous ones are terminated and it was created long after the last of them (a step submits
    its children within seconds). Calcfunctions are ignored: they run inside a step and terminate immediately.
    """
    from aiida import orm

    children = [child for child in node.called if isinstance(child, (orm.WorkChainNode, orm.CalcJobNode))]
    groups: list[list] = []
    end = last = None
    active = False  # some child created so far is not terminated
    for child in sorted(children, key=lambda child: child.ctime):
        created = child.ctime.timestamp()
        if end is None or created > end or (not active and created - last > BURST_SECONDS):
            groups.append([])
        groups[-1].append(child)
        stop = child.mtime.timestamp() if child.is_terminated else float('inf')
        end = stop if end is None else max(end, stop)
        active = active or not child.is_terminated
        last = created
    return groups


def _is_restart_workchain(node) -> bool:
    from aiida.engine import BaseRestartWorkChain

    try:
        return issubclass(node.process_class, BaseRestartWorkChain)
    except Exception:
        return False


# ------------------------------------------------------------------------------------- inspector


@dataclasses.dataclass
class Stage:
    """One phase of a WorkChain, for the "stages" view."""

    name: str  # phase name or, once it ran, the description of the step that ran it
    status: str  # 'done', 'running', 'pending' or 'skipped'
    batch: list = dataclasses.field(default_factory=list)  # children of its last batch
    runs: int = 0  # batches launched by this phase (more than 1 for a loop, e.g. relax iterations)


@dataclasses.dataclass
class Position:
    step: str | None = None
    description: str | None = None  # None: transparent, not shown in the "doing" line
    progress: float | None = None  # 0..1, None if unknown
    batch: list = dataclasses.field(default_factory=list)  # active children batch, launched by the current step
    attempt: int = 0  # iteration of a BaseRestartWorkChain (PwBaseWorkChain, ...)


class Inspector:
    """Computes (and caches) the position of WorkChains in their outline."""

    def __init__(self, phases: dict[str, Phases]):
        self.phases = phases
        self._positions: dict[int, Position] = {}
        self._reports: dict[int, Report | None] = {}
        self._logs: dict[int, list[tuple[float, str]]] = {}
        self._batches: dict[int, list[list]] = {}

    def report(self, node) -> Report | None:
        if node.pk not in self._reports:
            self._reports[node.pk] = last_report(node)
        return self._reports[node.pk]

    def batches(self, node) -> list[list]:
        if node.pk not in self._batches:
            self._batches[node.pk] = batches(node)
        return self._batches[node.pk]

    def logs(self, node) -> list[tuple[float, str]]:
        """(time, step) of the `self.report()` messages of ``node``, oldest first."""
        from aiida import orm

        if node.pk not in self._logs:
            qb = orm.QueryBuilder().append(orm.Log, filters={'dbnode_id': node.pk}, project=['time', 'message'], tag='log')
            entries = []
            for when, message in qb.order_by({'log': {'time': 'asc'}}).iterall():
                match = REPORT_PREFIX.match(message)
                if match:
                    entries.append((when.timestamp(), match.group(1)))
            self._logs[node.pk] = entries
        return self._logs[node.pk]

    def _batch_phases(self, node, groups: list[list], phases: Phases) -> list[tuple[int, str | None]]:
        """Phase index (and step, if known) of each batch of children of ``node``.

        The launching steps report right before or after submitting (e.g. "launching PwBaseWorkChain<pk>"): each report
        of a phase step goes to the batch that started closest to it (within a minute), and tells its step. A batch
        without such a report gets the phase after the previous one (or the last phase, for a loop at the end).
        """
        starts = [min(child.ctime.timestamp() for child in group) for group in groups]
        best: dict[int, tuple[float, str]] = {}  # batch index -> (distance in s, step)
        for time, step in self.logs(node):
            if step not in phases.steps or not starts:
                continue
            index = min(range(len(starts)), key=lambda i: abs(starts[i] - time))
            distance = abs(starts[index] - time)
            if distance <= REPORT_WINDOW_SECONDS and (index not in best or distance < best[index][0]):
                best[index] = (distance, step)
        result: list[tuple[int, str | None]] = []
        for index in range(len(groups)):
            if index in best:
                step = best[index][1]
                result.append((phases.steps[step][0], step))
            else:
                result.append((min(result[-1][0] + 1, phases.count - 1) if result else 0, None))
        return result

    def stages(self, node) -> list[Stage] | None:
        """The phases of ``node`` in outline order, with their status; None if it has none (unknown or transparent)."""
        from aiida import orm

        phases = self.phases.get(node.process_label)
        if not phases or not phases.count or not isinstance(node, orm.WorkChainNode):
            return None
        groups = self.batches(node)
        assigned = self._batch_phases(node, groups, phases)
        position = self.position(node)
        if position.batch:  # waiting for the batch of the phase in progress
            current = assigned[-1][0]
        elif node.is_terminated:
            current = phases.count
        else:  # running a step between phases (or not started): the next phase of the outline is still ahead
            try:
                steps = _outline_steps(node.process_class)
                following = steps[steps.index(position.step):] if position.step else steps
            except Exception:
                following = []
            current = min((phases.steps[s][0] for s in following if s in phases.steps), default=phases.count)
            if assigned:
                current = max(current, assigned[-1][0] + 1)

        result = []
        for index, name in enumerate(phases.names):
            runs = [(group, step) for group, (i, step) in zip(groups, assigned) if i == index]
            if runs:
                group, step = runs[-1]
                label = phases.steps[step][1] if step else name
                status = 'running' if position.batch and group is groups[-1] else 'done'
                result.append(Stage(label, status, group, len(runs)))
            else:
                result.append(Stage(name, 'skipped' if index < current else 'pending'))
        return result

    def position(self, node) -> Position:
        if node.pk not in self._positions:
            self._positions[node.pk] = self._position(node)
        return self._positions[node.pk]

    def _position(self, node) -> Position:
        from aiida import orm

        if not isinstance(node, orm.WorkChainNode):
            return Position()
        report = self.report(node)
        step = current_step(node, report.step if report else None)
        groups = self.batches(node)
        batch = groups[-1] if groups and not all(child.is_terminated for child in groups[-1]) else []
        completed = len(groups) - (1 if batch else 0)
        position = Position(step=step, batch=batch, attempt=len(groups) if _is_restart_workchain(node) else 0)

        phases = self.phases.get(node.process_label)
        if phases is None:  # unknown WorkChain: just the step name
            position.description = pretty(step)
        elif phases.count and step is None:  # not started yet
            position.progress = 0.0
        elif phases.count:
            position.description, position.progress = self._phase(node, step, phases, completed, batch)
        return position

    def _phase(self, node, step: str, phases: Phases, completed: int, batch: list) -> tuple[str | None, float]:
        """Description of the current step and progress = (completed batches + fraction of the current one) / expected batches.

        Expected batches = those already completed + the phases still ahead, so skipped phases do not count.
        """
        if step in phases.steps:
            index, description = phases.steps[step]
            done = sum(1.0 if child.is_terminated else (self.position(child).progress or 0.0) for child in batch)
            fraction = done / len(batch) if batch else 0.0
            return description, (completed + fraction) / (completed + phases.count - index)

        # Steps between phases (setup, gather_*, fitting, finalize...): the next phase has not started yet
        try:
            steps = _outline_steps(node.process_class)
            following = steps[steps.index(step) + 1 :]
        except Exception:
            following = []
        next_index = min((phases.steps[s][0] for s in following if s in phases.steps), default=phases.count)
        expected = completed + phases.count - next_index
        return pretty(step), (completed / expected if expected else 1.0)

    def doing(self, node) -> list[str]:
        """What ``node`` is doing, following its active sub-processes, e.g. ['Zero-field SCFs', 'attempt 2']."""
        from aiida import orm

        position = self.position(node)
        parts = []
        if position.description:
            done = sum(child.is_terminated for child in position.batch)
            counter = f' ({done}/{len(position.batch)} done)' if len(position.batch) > 1 else ''
            parts.append(position.description + counter)
        if position.attempt > 1:
            parts.append(f'attempt {position.attempt}')

        active = [child for child in position.batch if not child.is_terminated and isinstance(child, orm.WorkChainNode)]
        if len(active) == 1:
            parts += self.doing(active[0])
        elif active:
            counts = Counter(' › '.join(self.doing(child)) for child in active)
            counts.pop('', None)
            if counts:
                parts.append(', '.join(f'{count}× {text}' for text, count in counts.most_common()))
        return parts
