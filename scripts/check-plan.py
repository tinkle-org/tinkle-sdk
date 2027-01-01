"""Check a supplied implementation tracker without editing it or requiring host bindings."""

import argparse
from collections import Counter
from pathlib import Path
import re
import runpy

native = runpy.run_path(str(Path(__file__).with_name('native-coverage.py')))
require = native['require']


def table(text, name):
    start, end = (f'<!-- {name}:{part} -->' for part in ('start', 'end'))
    require(text.count(start) == text.count(end) == 1 and text.index(start) < text.index(end), name)
    for line in text.split(start)[1].split(end)[0].splitlines():
        if line.startswith('| ') and not line.startswith(('| Service |', '| RPC |', '| Tags |', '| Tag |')):
            yield line[2:-2].split(' | ')


def ownership(text, rpcs, updates):
    stages = {str(n) for n in range(1, 11)}
    roles = 'Sync Repair Command Runtime Protected Transfer Request External Compatibility'.split()
    owners = {}
    for service, stage, role, methods in table(text, 'owners'):
        require(stage in stages and role in roles and methods.split(), f'invalid {service} assignment')
        for method in methods.split():
            key = f'{service}/{method}'
            require(key in rpcs and key not in owners, f'unknown or duplicate RPC owner: {key}')
            require((role == 'External') == (rpcs[key]['scope'] == 'Gap'), f'external scope: {key}')
            owners[key] = stage
    require(owners.keys() == rpcs.keys(), f'unassigned RPCs: {rpcs.keys() - owners.keys()}')

    tags = {}
    for ranges, stage, policy in table(text, 'update-owners'):
        require(stage in stages and policy.strip(), f'invalid update assignment: {ranges}')
        for span in ranges.split(','):
            first, _, last = span.partition('-')
            lo, hi = int(first), int(last or first)
            require(1 <= lo <= hi <= len(updates), f'invalid tag range: {span}')
            for tag in range(lo, hi + 1):
                require(tag not in tags, f'duplicate update owner: {tag}')
                tags[tag] = stage
    require(tags.keys() == updates.keys(), f'unassigned updates: {updates.keys() - tags.keys()}')
    return Counter(owners.values()), Counter(tags.values())


def checklist(text):
    work = text.split('## Work order\n')[1].split('## Verification record')[0]
    sections = {}
    for part in re.split(r'^### ', work, flags=re.M)[1:]:
        title, body = part.split('\n', 1)
        require(title not in sections, f'duplicate section: {title}')
        tasks = re.findall(r'^- \[([ x])\] (.*)', body, re.M)
        done = sum(mark == 'x' for mark, _ in tasks)
        blocked = sum(mark == ' ' and task.startswith('BLOCKED:') for mark, task in tasks)
        sections[title] = (done, len(tasks) - done, blocked)
    require([t.split('.')[0] for t in sections] == [str(i) for i in range(12)] +
            ['External decisions', 'Paired acceptance'], 'work sections missing or reordered')
    sections['**Total**'] = tuple(map(sum, zip(*sections.values())))
    dashboard = text.split('| Section | Checked |')[1].split('<!-- counts:end -->')[0]
    expected = [f'| {name} | {a} | {b} | {c} |' for name, (a, b, c) in sections.items()]
    require([s for s in dashboard.splitlines() if s.startswith('| ')] == expected,
            'expected checklist:\n' + '\n'.join(expected))
    return sections['**Total**']


def service_counts(text, rpcs):
    services = {}
    for key, row in rpcs.items():
        service, method = key.split('/')
        app = row['application']
        values = (1, row['execution'] == 'focused', app == 'focused', app == 'open', app == 'cache-only',
                  app == 'blocked', row['response_updates'], row['response_handling'] == 'open',
                  row['scope'] == 'Mobile', method in native['CANDIDATES'].get(service, {}))
        counts = services.setdefault(service, [0] * len(values))
        for index, value in enumerate(values):
            counts[index] += value
    services['**Total**'] = tuple(map(sum, zip(*services.values())))
    dashboard = text.split('| Service | RPCs |')[1].split('Work packages')[0]
    expected = [f'| {name} | ' + ' | '.join(map(str, services[name])) + ' |'
                for name in sorted(services, key=lambda name: (name == '**Total**', name))]
    require([s for s in dashboard.splitlines() if s.startswith('| ')] == expected,
            'expected service counts:\n' + '\n'.join(expected))


def host_counts(text):
    # Human signoff is independent of fixture or route presence.
    replies, qualified = [], []
    for name, _, _, _, _, reply, verified, *_ in table(text, 'methods'):
        if reply == '—':
            require(verified == '—', f'unexpected response signoff: {name}')
            continue
        require(verified in ('[x]', '[ ]'), f'invalid response signoff: {name}')
        replies.append(verified)
    for _, name, _, fixture, mark in table(text, 'updates'):
        require(mark == '[ ]' or mark == fixture == '[x]', f'invalid recipient signoff: {name}')
        qualified.append(mark)
    metrics = text.split('<!-- counts:start -->')[1].split('<!-- counts:end -->')[0].splitlines()
    for label, marks in [('Reviewed command dispositions (Rust host)', replies),
                         ('Qualified recipient policies (Rust host)', qualified)]:
        expected = f'| {label} | {len(marks)} | {marks.count("[x]")} | {marks.count("[ ]")} |'
        require([row for row in metrics if row.startswith(f'| {label} |')] == [expected],
                f'expected host count: {expected}')


def caller_counts(text):
    """Reconcile manual caller review without inferring device acceptance."""
    reviewed = []
    for name, scope, *_, candidate, caller, _ios, _android in table(text, 'methods'):
        if scope == 'Mobile':
            require(caller in ('[ ]', '[x]'), f'invalid caller review: {name}')
            require(caller != '[x]' or candidate.startswith('[x] `'), f'caller lacks a typed path: {name}')
            reviewed.append(caller)
        else:
            require(caller == ('[ ]' if scope == 'Gap' else 'N/A'), f'wrong caller scope: {name}')
    label = 'Mobile caller paths reviewed in the restricted integration (source and injected checks only)'
    expected = f'| {label} | {len(reviewed)} | {reviewed.count("[x]")} | {reviewed.count("[ ]")} |'
    metrics = text.split('<!-- counts:start -->')[1].split('<!-- counts:end -->')[0].splitlines()
    require([row for row in metrics if row.startswith(f'| {label} |')] == [expected],
            f'expected caller count: {expected}')


def check(text, mobile, proto):
    ledger = native['SDK']['check']()
    joined = native['mobile_rows'](ledger['rpcs'], mobile)
    rpcs = {path.removeprefix('/tinkle.v1.').replace('Service/', '/'): row for path, row in joined.items()}
    updates = native['unique'](((int(tag), name) for name, tag in re.findall(
        r'^\s+(\w+) \w+ = (\d+) ', proto.split('oneof change {')[1].split('}')[0], re.M)), 'schema tags')
    require(len(updates) == len(ledger['recipient_updates']) and
            set(updates.values()) == ledger['recipient_updates'].keys(), 'update schema drift')
    counts = ownership(text, rpcs, updates)
    service_counts(text, rpcs)
    seen = set()
    for label, scope, route, execution, app, reply, _, ffi, *_ in table(text, 'methods'):
        key = label.strip('`')
        require(key in rpcs and key not in seen, f'unknown or duplicate RPC: {key}')
        seen.add(key)
        row = rpcs[key]
        expected = {'focused': '[x]', 'blocked': '[ ] blocked', 'cache-only': '[ ] cache-only'}
        require((scope, route, execution, app, reply) == (
            row['scope'], row['route'], expected.get(row['execution'], '[ ]'),
            expected.get(row['application'], '[ ]'), row['response_handling'].replace('no-field', '—')),
            f'RPC evidence drift: {key}')
        service, method = key.split('/')
        candidate = native['CANDIDATES'].get(service, {}).get(method)
        if scope == 'Mobile':
            require(ffi == (f'[x] `{candidate}`' if candidate else '[ ]'), f'candidate drift: {key}')
    require(seen == rpcs.keys(), f'missing RPCs: {rpcs.keys() - seen}')
    seen = set()
    for number, variant, policy, fixture, _ in table(text, 'updates'):
        tag = int(number)
        require(tag not in seen and variant == f'`{updates[tag]}`', f'update tag drift: {tag}')
        seen.add(tag)
        row = ledger['recipient_updates'][updates[tag]]
        require(policy == row['recipient'] and fixture == ('[x]' if row['evidence'] == 'test-only' else '[ ]'),
                f'update evidence drift: {variant}')
    require(seen == updates.keys(), f'missing update tags: {updates.keys() - seen}')
    host_counts(text)
    caller_counts(text)
    return counts, checklist(text)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('plan', 'mobile_ledger', 'update_proto'):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    try:
        counts, tasks = check(args.plan.read_text(), args.mobile_ledger.read_text(), args.update_proto.read_text())
    except (ValueError, KeyError, IndexError, OSError) as error:
        parser.error(str(error))
    for label, totals in zip(('RPCs', 'Updates'), counts):
        print(label, sum(totals.values()), 'by primary stage:', dict(sorted(totals.items(), key=lambda x: int(x[0]))))
    print('Checked / open / blocked within open:', *tasks)
