"""Compare unformatted UniFFI 0.32.2 declarations, using Swift type spelling."""

import re


SCALARS = {'ByteArray': 'Data', 'String': 'String', 'Double': 'Double', 'Boolean': 'Bool',
           'Int': 'Int32', 'Long': 'Int64', 'UInt': 'UInt32', 'ULong': 'UInt64',
           'UByte': 'UInt8', 'UShort': 'UInt16'}


def checked(pairs, label):
    result = {}
    for name, value in pairs:
        if name in result:
            raise ValueError(f'duplicate {label}: {name}')
        result[name] = value
    return result


def kotlin_type(value, records=()):
    if value.endswith('?'):
        return kotlin_type(value[:-1], records) + '?'
    if value.startswith('List<') and value.endswith('>'):
        return '[' + kotlin_type(value[5:-1], records) + ']'
    if value.startswith('kotlin.'):
        if value[7:] not in SCALARS:
            raise ValueError(f'unsupported Kotlin scalar: {value}')
        return SCALARS[value[7:]]
    value = value.removeprefix('com.tinkle.sdk.')
    return value if value in records else kotlin_error(value)


def kotlin_error(value):
    return value.removesuffix('Exception') + 'Error' if value.endswith('Exception') else value


def fields(text, kotlin=False, records=()):
    pairs = []
    for i, field in enumerate(text.split(',') if text.strip() else [], 1):
        field = re.sub(r'^(?:var|val) ', '', field.strip()).removesuffix(' = null')
        label, sep, value = field.replace('`', '').partition(':')
        if not sep:
            label, value = f'v{i}', field
        value = value.strip()
        if kotlin:
            value = kotlin_type(value, records)
        pairs.append((label, value))
    return checked(pairs, 'field')


def definitions(swift, kotlin):
    # Generated converter structs and computed LocalizedError properties are not data.
    records = checked(((name, fields(','.join(re.findall(r'^    public var (.*)$', body, re.M))))
                       for name, body in re.findall(r'^public struct (\w+)[^\n]*\{(.*?)^\}', swift, re.M | re.S)
                       if not name.startswith('FfiConverter')), 'Swift record')
    other = checked(((name, fields(body, True, records)) for name, body in
                     re.findall(r'^data class (\w+)\s*\(([^)]*)\)', kotlin, re.M)), 'Kotlin record')
    for name in sorted(records.keys() | other.keys()):
        if list(records.get(name, {}).items()) != list(other.get(name, {}).items()) or not records.get(name):
            raise ValueError(f'record drift: {name}: {records.get(name)} != {other.get(name)}')

    enums = {}
    errors = set()
    for name, header, body in re.findall(r'^public\s+enum (\w+)([^\n]*)\{(.*?)^\}', swift, re.M | re.S):
        if name in enums or name in records:
            raise ValueError(f'duplicate type: {name}')
        if 'Swift.Error' in header:
            errors.add(name)
        cases = re.findall(r'^    case (\w+)(?:\(([^)]*)\))? *$', body, re.M)
        enums[name] = checked(((case, fields(args)) for case, args in cases), name)

    seen = set()
    for kind, raw, header, body in re.findall(r'^(sealed|enum) class (\w+)([^\n]*)\{(.*?)^\}', kotlin, re.M | re.S):
        name = kotlin_error(raw) if 'kotlin.Exception' in header else kotlin_type(raw)
        if name in seen or not enums.get(name) or (name in errors) != ('kotlin.Exception' in header):
            raise ValueError(f'unknown or duplicate enum: {name}')
        seen.add(name)
        if kind == 'enum':
            cases = [(case, {}) for case in re.findall(r'^    (\w+)[,;]', body, re.M)]
            expected = [(re.sub(r'([a-z0-9])([A-Z])', r'\1_\2', case).upper(), args)
                        for case, args in enums[name].items()]
        else:
            cases = [(case, fields(args, True, records)) for case, args in re.findall(
                rf'^    (?:data class|class|object) (\w+)(?:\(([^)]*)\))?\s*:\s*{raw}\(\)', body, re.M)]
            expected = [(case[0].upper() + case[1:], args) for case, args in enums[name].items()]
        if (len(cases) != len(expected) or any(a != b or list(x.items()) != list(y.items())
                                              for (a, x), (b, y) in zip(cases, expected))):
            raise ValueError(f'enum drift: {name}: {expected} != {cases}')
    if seen != enums.keys():
        raise ValueError(f'missing Kotlin enums: {enums.keys() - seen}')
    return records, enums, errors


def exposure(roots, records, enums, handles, selected=None):
    paths = {'bytes': [], 'strings': [], 'handles': [], 'nested_bytes': []}

    def visit(path, value, ancestors):
        name = value.removesuffix('?')
        if name.startswith('[') and name.endswith(']'):
            visit(path + '[]', name[1:-1], ancestors)
        elif name in ('Data', 'String'):
            paths['bytes' if name == 'Data' else 'strings'].append(path)
            if name == 'Data' and ancestors:
                paths['nested_bytes'].append(ancestors[-1])
        elif name in handles:
            paths['handles'].append(f'{path}:{name}')
        elif name in ancestors or name in SCALARS.values():
            return
        elif name in records:
            for label, field in records[name].items():
                visit(f'{path}.{label}', field, ancestors + [name])
        elif name in enums:
            for case, args in enums[name].items():
                if selected and path in selected and case != selected[path]:
                    continue
                for label, field in args.items():
                    visit(f'{path}.{case}.{label}', field, ancestors + [name])
        else:
            raise ValueError(f'unknown native type: {path}: {value}')

    for label, value in roots.items():
        visit(label, value, [])
    paths['nested_bytes'] = sorted(set(paths['nested_bytes']))
    return paths


def operation_paths(graph, key, actions):
    op = graph['operations'][key]
    roots = dict(op['inputs'])
    selected = {}
    for action in actions:
        case = action[0].lower() + action[1:]
        matches = [label for label, name in roots.items() if case in graph['enums'].get(name, {})]
        if len(matches) != 1 or matches[0] in selected:
            raise ValueError(f'unknown or ambiguous case: {key}:{action}')
        selected[matches[0]] = case
    for label in ('result', 'error'):
        if op[label]:
            roots['$' + label] = op[label]
    return dict(operation=key, selected=selected, **exposure(
        roots, graph['records'], graph['enums'], graph['handles'], selected))


# Bind the error converter to the actual FFI call, not the nearest @Throws or
# a same-named method on another object. Constructors have implicit return types.
SWIFT_CALL = r'^(?:open func |public (?:static )?func |public convenience )`?(\w+)`?\(([^)]*)\)([^\n{]*)\{'
KOTLIN_CALL = r'(?:(suspend )?fun `(\w+)`|\b(constructor))\(([^)]*)\) *(: *[\w.<>?]+)?\s*(?:\{|=|:\s*this\()'
SYMBOL = r'\buniffi_tinkle_sdk_ffi_fn_((?:method|constructor|func)_\w+)\('


def calls(source, swift, owners):
    records = set(re.findall(r'^data class (\w+)', source, re.M))
    matches = list(re.finditer(SWIFT_CALL if swift else KOTLIN_CALL, source, re.M))
    for i, match in enumerate(matches):
        body = source[match.end():matches[i+1].start() if i+1 < len(matches) else None]
        symbols = re.findall(SYMBOL, body)
        if not symbols:
            continue
        if len(symbols) != 1:
            raise ValueError(f'ambiguous native call: {symbols}')
        symbol = symbols[0]
        kind, _, rest = symbol.partition('_')
        owner = owners[rest.partition('_')[0]] if kind != 'func' else None
        if swift:
            name, args, suffix = match.groups()
            flags, _, result = suffix.partition('->')
            result = result.strip()
            asynchronous = 'async' in flags
            errors = re.findall(r'(?:errorHandler: |rustCallWithError\()FfiConverterType(\w+)_lift', body)
            if ('throws' in flags) != bool(errors):
                raise ValueError(f'missing or unexpected Swift error: {symbol}')
        else:
            suspend, name, constructor, args, suffix = match.groups()
            name = 'init' if constructor else name
            result = kotlin_type((suffix or '').lstrip(': '), records)
            asynchronous = bool(suspend)
            errors = [kotlin_error(sync or async_error) for sync, async_error in re.findall(
                r'uniffiRustCallWithError\((\w+Exception)\)|\b(\w+Exception)\.ErrorHandler', body)]
        if len(errors) > 1:
            raise ValueError(f'ambiguous native error: {symbol}')
        if name == 'init' and kind == 'constructor':
            result = owner
        yield symbol, dict(owner=owner, name=name, inputs=fields(args, not swift, records), result=result or None,
                           asynchronous=asynchronous, error=errors[0] if errors else None)


def interfaces(source, swift, operations):
    records = set(re.findall(r'^data class (\w+)', source, re.M))
    pattern = (r'^public protocol (\w+): AnyObject, Sendable \{(.*?)^\}' if swift else
               r'^public interface (\w+) \{(.*?)^\}')
    methods = {}
    blocks = checked(re.findall(pattern, source, re.M | re.S), 'interface')
    for raw, body in blocks.items():
        owner = raw.removesuffix('Protocol' if swift else 'Interface')
        declaration = (r'^    func (\w+)(\(([^)]*)\)(.*))$' if swift else
                       r'^    (?:suspend )?fun `(\w+)`(\(([^)]*)\)(.*))$')
        for match in re.finditer(declaration, body, re.M):
            name, signature, args, suffix = match.groups()
            key = f'{owner}.{name}'
            op = operations.get(key)
            result = (suffix.partition('->')[2].strip() if swift else kotlin_type(suffix.lstrip(': '), records))
            if (not op or key in methods or list(fields(args, not swift, records).items()) != list(op['inputs'].items())
                    or (result or None) != op['result']
                    or (('async' in suffix if swift else 'suspend fun' in match[0]) != op['asynchronous'])
                    or (swift and ('throws' in suffix) != bool(op['error']))):
                raise ValueError(f'interface drift: {key}')
            methods[key] = signature
    expected = {k for k, op in operations.items() if op['symbol'].startswith('method_')}
    if methods.keys() != expected:
        raise ValueError(f'method inventory drift: {methods.keys() ^ expected}')
    return methods


def compare(swift, kotlin, checksums):
    swift, kotlin = (re.sub(r'/\*.*?\*/', '', text, flags=re.S) for text in (swift, kotlin))
    records, enums, errors = definitions(swift, kotlin)
    protocols = re.findall(r'^public protocol (\w+): AnyObject, Sendable', swift, re.M)
    expected = {p.removesuffix('Protocol') + 'Interface' if p.endswith('Protocol') else p for p in protocols}
    actual = set(re.findall(r'^public interface (\w+) \{', kotlin, re.M))
    if actual != expected:
        raise ValueError(f'interface owners differ: {actual ^ expected}')
    owners = checked(((n.lower(), n) for n in (p.removesuffix('Protocol') for p in protocols)), 'owner')
    handles = set(owners.values())
    left = checked(calls(swift, True, owners), 'Swift export')
    right = checked(calls(kotlin, False, owners), 'Kotlin export')
    for language, operations in [('Swift', left), ('Kotlin', right)]:
        if operations.keys() != checksums.keys():
            raise ValueError(f'{language} export drift: {sorted(operations.keys() ^ checksums.keys())}')
    operations = {}
    graph = dict(operations=operations, records=records, enums=enums, errors=sorted(errors), handles=sorted(handles))
    for symbol, op in left.items():
        other = right[symbol]
        if op != other or list(op['inputs']) != list(other['inputs']):
            raise ValueError(f'operation drift: {symbol}: {op} != {other}')
        if op['error'] and op['error'] not in errors:
            raise ValueError(f'unknown error: {symbol}')
        key = f"{op['owner'] or 'module'}.{op['name']}"
        if key in operations:
            raise ValueError(f'duplicate operation: {key}')
        operations[key] = dict(op, symbol=symbol)
        operations[key].update(operation_paths(graph, key, []))
    left = interfaces(swift, True, operations)
    right = interfaces(kotlin, False, operations)
    return {k.removeprefix('TinkleClient.'): (s, right[k]) for k, s in left.items()}, graph
