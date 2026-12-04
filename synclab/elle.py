"""List-append history checker: one version order per key, dependency edges between transactions, cycle search."""

from __future__ import annotations

import itertools

from synclab.sim import Op

Edges = dict[int, set[int]]


def elements(text: str | None) -> tuple[int, ...]:
    if not text:
        return ()
    return tuple(int(part) if part.isdigit() else -1 for part in text.split(","))


def components(edges: Edges) -> list[list[int]]:
    index: dict[int, int] = {}
    low: dict[int, int] = {}
    stacked: set[int] = set()
    stack: list[int] = []
    found: list[list[int]] = []
    for root in list(edges):
        if root in index:
            continue
        index[root] = low[root] = len(index)
        stack.append(root)
        stacked.add(root)
        work = [(root, iter(sorted(edges.get(root, ()))))]
        while work:
            node, successors = work[-1]
            descended = False
            for successor in successors:
                if successor not in index:
                    index[successor] = low[successor] = len(index)
                    stack.append(successor)
                    stacked.add(successor)
                    work.append((successor, iter(sorted(edges.get(successor, ())))))
                    descended = True
                    break
                if successor in stacked:
                    low[node] = min(low[node], index[successor])
            if descended:
                continue
            work.pop()
            if work:
                low[work[-1][0]] = min(low[work[-1][0]], low[node])
            if low[node] != index[node]:
                continue
            component = []
            while True:
                member = stack.pop()
                stacked.discard(member)
                component.append(member)
                if member == node:
                    break
            if len(component) > 1:
                found.append(sorted(component))
    return found


def realtime(ops: list[Op]) -> Edges:
    moments = sorted(
        [(op.invoked, 0, op.index) for op in ops if op.status != "fail"]
        + [(op.completed, 1, op.index) for op in ops if op.status == "ok"]
    )
    edges: Edges = {}
    before: dict[int, frozenset[int]] = {}
    frontier: set[int] = set()
    for completes, index in [moment[1:] for moment in moments]:
        if not completes:
            before[index] = frozenset(frontier)
            for earlier in frontier:
                edges.setdefault(earlier, set()).add(index)
            continue
        frontier -= before[index]
        frontier.add(index)
    return edges


def merged(first: Edges, second: Edges) -> Edges:
    return {node: first.get(node, set()) | second.get(node, set()) for node in first.keys() | second.keys()}


def describe(component: list[int], ops: list[Op]) -> str:
    shown = "; ".join(f"#{index} {ops[index].call} {ops[index].status}" for index in component[:4])
    return f"cycle of {len(component)} transactions: {shown}"


def analyze(ops: list[Op], finals: dict[int, dict[int, tuple[int, ...]]]) -> dict[str, list[str]]:
    problems: dict[str, list[str]] = {
        name: [] for name in ("no-dup", "no-garbage", "no-lost", "serializable", "strict-serializable", "session-order")
    }
    writer = {micro[2]: op for op in ops for micro in op.call if micro[0] == "append"}
    seen: dict[int, list[tuple[tuple[int, ...], Op | None]]] = {}
    for op in ops:
        if op.status != "ok":
            continue
        for micro, result in zip(op.call, op.results, strict=True):
            if micro[0] == "r":
                seen.setdefault(micro[1], []).append((elements(result[0][0] if result else None), op))
    for final in finals.values():
        for key, version in final.items():
            seen.setdefault(key, []).append((version, None))

    order = {key: max((version for version, reader in found), key=len) for key, found in seen.items()}
    for key, version in sorted(order.items()):
        if len(set(version)) != len(version):
            problems["no-dup"].append(f"key {key} holds an element twice: {version}")
        for element in version:
            if element not in writer:
                problems["no-garbage"].append(f"key {key} holds {element}, which nobody appended")
                continue
            if writer[element].status == "fail":
                problems["no-garbage"].append(f"key {key} holds {element} from failed #{writer[element].index}")

    for node, final in sorted(finals.items()):
        for op in ops:
            if op.status != "ok":
                continue
            for micro in op.call:
                if micro[0] == "append" and micro[2] not in final.get(micro[1], ()):
                    problems["no-lost"].append(
                        f"n{node} lost acknowledged append {micro[2]} to key {micro[1]} (#{op.index})"
                    )

    edges: Edges = {}
    for key, found in sorted(seen.items()):
        version = order[key]
        writers = [writer[element] for element in version if element in writer]
        for earlier, later in itertools.pairwise(writers):
            if earlier is not later:
                edges.setdefault(earlier.index, set()).add(later.index)
        for read, reader in found:
            if read != version[: len(read)]:
                who = f"#{reader.index}" if reader else "a final state"
                problems["serializable"].append(f"key {key}: {who} saw {read}, not a prefix of {version}")
                continue
            if not reader:
                continue
            if read and read[-1] in writer and writer[read[-1]] is not reader:
                edges.setdefault(writer[read[-1]].index, set()).add(reader.index)
            if len(read) < len(version) and version[len(read)] in writer and writer[version[len(read)]] is not reader:
                edges.setdefault(reader.index, set()).add(writer[version[len(read)]].index)

    plain = components(edges)
    problems["serializable"].extend(describe(component, ops) for component in plain)
    if not plain:
        timed = components(merged(edges, realtime(ops)))
        problems["strict-serializable"].extend(describe(component, ops) for component in timed)
    problems["strict-serializable"].extend(problems["serializable"])

    for node, final in sorted(finals.items()):
        for key, version in sorted(final.items()):
            position = {element: place for place, element in enumerate(version)}
            last: dict[int, int] = {}
            for element in sorted(element for element in version if element in writer):
                op = writer[element]
                if op.status != "ok":
                    continue
                if position[element] < last.get(op.client, -1):
                    problems["session-order"].append(
                        f"n{node} key {key}: client {op.client}'s {element} is out of order"
                    )
                last[op.client] = max(last.get(op.client, -1), position[element])
    return problems
