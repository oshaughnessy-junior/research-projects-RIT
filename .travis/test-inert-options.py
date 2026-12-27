#!/usr/bin/env python3
"""Every option a bin/ driver declares must be read, or be listed in inert_options.txt.

An option that is declared and never read parses, appears in --help, and does nothing
(CIP --lnL-protect-overflow is the known case).  No test that runs the driver sees it.

An option counts as READ when its dest appears as
  * an attribute load on a parsed namespace:  opts.foo
  * a literal lookup:  getattr(opts, "foo"),  vars(opts)["foo"],  opts.__dict__["foo"]
  * any string equal to the dest, in a file that also reads its namespace through a
    computed name:  for n in ("foo", "bar"): getattr(opts, n)
  * a flag string "--foo", in a file whose computed name is made from flags:
    getattr(opts, flag[2:].replace("-", "_"))
  * a parameter of a function in the same file called as main(**vars(opts))
  * any of these in an in-repo RIFT module that the driver hands its namespace to.
Assigning opts.foo, and hasattr(opts, "foo"), are not reads.

The baseline can only shrink: an unread option with no entry fails, and so does an entry
whose option is now read or no longer declared.  The class and format of an entry are
described at the top of inert_options.txt.

Not covered: options read but not acted on, options with a computed flag name, and
option parsers outside bin/.  Unsure cases count as read, so this can miss an inert
option but should not invent one.

    python .travis/test-inert-options.py           # the gate
    python .travis/test-inert-options.py --list    # every unread option, with its line

Stdlib only; nothing is imported from RIFT.
"""
import ast
import os
import re
import sys
import warnings

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BASELINE = os.path.join(".travis", "inert_options.txt")
CODE = os.path.join("MonteCarloMarginalizeCode", "Code")
CLASSES = ("COMPAT", "INDIRECT", "INERT")

# Names that always mean "parsed options", for functions that take the namespace as an
# argument.  Names assigned from parse_args() are added per file.
NAMESPACE_NAMES = {"opts", "args", "options", "my_opts"}
PARSE_CALLS = {"parse_args", "parse_known_args", "parse_intermixed_args",
               "parse_known_intermixed_args"}
DECLARE_CALLS = {"add_argument", "add_option"}
# Handing the namespace to one of these does not send it to another module.
NOT_A_HANDOFF = {"getattr", "setattr", "hasattr", "delattr", "vars", "print", "str", "repr"}


def _parse(path):
    with open(path, encoding="utf-8", errors="replace") as f:
        src = f.read()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")      # invalid escapes in old docstrings
        return ast.parse(src, filename=path)


def _call_name(call):
    f = call.func
    return f.attr if isinstance(f, ast.Attribute) else getattr(f, "id", None)


def _dotted(node):
    parts = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    if isinstance(node, ast.Name):
        return ".".join([node.id] + parts[::-1])
    return None


def declared_options(tree):
    """[(scope, dest, flag, line)]; scope is the innermost enclosing function, or ''."""
    out = []

    def visit(node, scope):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            scope = node.name
        if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                and node.func.attr in DECLARE_CALLS):
            flags = [a.value for a in node.args
                     if isinstance(a, ast.Constant) and isinstance(a.value, str)]
            kw = {k.arg: k.value.value for k in node.keywords
                  if isinstance(k.value, ast.Constant)}
            if flags and kw.get("action") not in ("help", "version"):
                name = next((x for x in flags if x.startswith("--")), flags[0])
                dest = kw.get("dest") or name.lstrip("-").replace("-", "_")
                if dest != "==SUPPRESS==":
                    out.append((scope, dest, name, node.lineno))
        for child in ast.iter_child_nodes(node):
            visit(child, scope)

    visit(tree, "")
    return out


def _namespaces(tree):
    names = set(NAMESPACE_NAMES)
    for node in ast.walk(tree):
        if (isinstance(node, ast.Assign) and isinstance(node.value, ast.Call)
                and _call_name(node.value) in PARSE_CALLS):
            for target in node.targets:
                if isinstance(target, ast.Tuple):
                    target = target.elts[0]
                name = _dotted(target)
                if name:
                    names.add(name)
    return names


def reads(tree):
    """(names read, namespace is handed to other code)."""
    ns = _namespaces(tree)
    found, strings = set(), set()
    computed = from_flags = handoff = False
    functions = {n.name: n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef)}

    def is_ns(node):
        return _dotted(node) in ns

    def is_dict(node):           # vars(opts) or opts.__dict__
        if isinstance(node, ast.Call):
            return _call_name(node) == "vars" and bool(node.args) and is_ns(node.args[0])
        return isinstance(node, ast.Attribute) and node.attr == "__dict__" and is_ns(node.value)

    declaring = set()            # strings that belong to the declaration are not reads
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            name = _call_name(node)
            if name in DECLARE_CALLS or name in ("hasattr", "setattr"):
                declaring.update(id(x) for x in ast.walk(node))
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute) and isinstance(node.ctx, ast.Load) and is_ns(node.value):
            found.add(node.attr)
        if is_dict(node):
            computed = True
        if isinstance(node, ast.Call):
            name = _call_name(node)
            if name == "getattr" and len(node.args) > 1 and is_ns(node.args[0]):
                key = node.args[1]
                if isinstance(key, ast.Constant):
                    found.add(key.value)
                else:
                    computed = True
                    from_flags |= any(isinstance(x, ast.Call) and _call_name(x) == "replace"
                                      for x in ast.walk(key))
            elif name not in NOT_A_HANDOFF:
                passed = list(node.args) + [k.value for k in node.keywords]
                handoff = handoff or any(is_ns(a) for a in passed)
            if name in functions and any(k.arg is None and is_dict(k.value)
                                         for k in node.keywords):
                spec = functions[name].args
                found.update(a.arg for a in spec.args + spec.kwonlyargs)
        if (isinstance(node, ast.Constant) and isinstance(node.value, str)
                and id(node) not in declaring):
            strings.add(node.value)
    if computed:
        found |= strings
    if from_flags:
        found.update(s[2:].replace("-", "_") for s in strings if s.startswith("--"))
    return found, handoff


def _rift_modules(tree, code):
    """In-repo files of the RIFT modules this file imports."""
    names = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names.update(a.name for a in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module and not node.level:
            names.add(node.module)
            names.update(node.module + "." + a.name for a in node.names)
    out = []
    for name in sorted(n for n in names if n.split(".")[0] == "RIFT"):
        base = os.path.join(code, *name.split("."))
        out += [p for p in (base + ".py", os.path.join(base, "__init__.py")) if os.path.isfile(p)]
    return out


def unread_options(repo):
    """({(driver, scope, dest): (flag, line)}, set of declared keys) over bin/."""
    code = os.path.join(repo, CODE)
    bindir = os.path.join(code, "bin")
    unread, declared, module_reads = {}, set(), {}
    for driver in sorted(os.listdir(bindir)):
        path = os.path.join(bindir, driver)
        if not os.path.isfile(path):
            continue
        with open(path, encoding="utf-8", errors="replace") as f:
            head = f.readline()
            text = head + f.read()
        if "python" not in head and not driver.endswith(".py"):
            continue
        if not re.search(r"\.(add_argument|add_option)\(", text):
            continue
        tree = _parse(path)
        found, handoff = reads(tree)
        if handoff:
            for mod in _rift_modules(tree, code):
                if mod not in module_reads:
                    module_reads[mod] = reads(_parse(mod))[0]
                found = found | module_reads[mod]
        for scope, dest, flag, line in declared_options(tree):
            declared.add((driver, scope, dest))
            if dest not in found:
                unread.setdefault((driver, scope, dest), (flag, line))
    return unread, declared


def load_baseline(path):
    """[(line number, driver, scope or None, [dests] or None, class, reason)] and errors."""
    entries, errors = [], []
    with open(path, encoding="utf-8") as f:
        for i, raw in enumerate(f, 1):
            if not raw.strip() or raw.startswith("#"):
                continue
            parts = raw.split(None, 3)
            if len(parts) < 4 or parts[2] not in CLASSES:
                errors.append("%s:%d: expected '<driver>[::function] <dest>[,<dest>...]|* "
                              "%s <reason>'" % (BASELINE, i, "|".join(CLASSES)))
                continue
            target, dests, cls, reason = parts
            driver, sep, scope = target.partition("::")
            if dests == "*" and cls != "COMPAT":
                errors.append("%s:%d: only COMPAT may use '*'" % (BASELINE, i))
                continue
            entries.append((i, driver, scope if sep else None,
                            None if dests == "*" else dests.split(","), cls, reason.strip()))
    return entries, errors


def check(repo):
    """Problems, as printable strings; empty means the gate passes."""
    unread, declared = unread_options(repo)
    if not declared:
        return ["no options found under %s/bin: the scan is broken" % CODE]
    entries, problems = load_baseline(os.path.join(repo, BASELINE))
    covered = set()
    for i, driver, scope, dests, cls, reason in entries:
        where = "%s:%d" % (BASELINE, i)
        mine = {k for k in unread if k[0] == driver and scope in (None, k[1])}
        if dests is None:
            if not mine:
                problems.append("%s: %s has no unread option left; delete this line"
                                % (where, driver))
            covered |= mine
            continue
        if cls == "INDIRECT":
            m = re.search(r"via:(\S+)::(.+)$", reason)
            try:
                with open(os.path.join(repo, CODE, m.group(1)), encoding="utf-8") as f:
                    ok = m.group(2).strip() in f.read()
            except (AttributeError, OSError):
                ok = False
            if not ok:
                problems.append("%s: INDIRECT needs 'via:<file under Code/>::<source text of the "
                                "read>', and that text must still be there" % where)
        for dest in dests:
            hit = {k for k in mine if k[2] == dest}
            if hit & covered:
                problems.append("%s: %s %s is already listed above" % (where, driver, dest))
            covered |= hit
            if not hit:
                there = any(k[0] == driver and k[2] == dest and scope in (None, k[1])
                            for k in declared)
                problems.append("%s: %s %s %s; delete it from the list" % (
                    where, driver, dest,
                    "is read now" if there else "is no longer declared"))
    for key in sorted(set(unread) - covered):
        flag, line = unread[key]
        problems.append(
            "%s/bin/%s:%d: %s is declared but opts.%s is never read, so it does nothing.\n"
            "    Read it, or delete it.  If it is deliberate, add a line to %s."
            % (CODE, key[0], line, flag, key[2], BASELINE))
    return problems


def main(argv):
    if argv == ["--list"]:
        for (driver, scope, dest), (flag, line) in sorted(unread_options(REPO)[0].items()):
            print("%s%s:%d %s %s" % (driver, "::" + scope if scope else "", line, dest, flag))
        return 0
    if argv:
        print(__doc__)
        return 2
    problems = check(REPO)
    for p in problems:
        print("FAIL " + p)
    print("inert options: %s" % ("%d problem(s)" % len(problems) if problems else "OK"))
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
