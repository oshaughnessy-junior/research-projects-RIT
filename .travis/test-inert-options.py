#!/usr/bin/env python3
"""Every option a bin/ driver declares must be read, or be listed in inert_options.txt.

An option that is declared and never read parses, appears in --help, and does nothing
(CIP --lnL-protect-overflow is the known case).  No test that runs the driver sees it.

These count as a read of the option whose dest is "foo":
  * an attribute of the parsed namespace: opts.foo, parser.parse_args().foo,
    parser.parse_known_args()[0].foo, and the same through an alias, a copy, a conditional,
    a function that returns the namespace, or a function that receives it;
  * a literal lookup: getattr(opts, "foo"), vars(opts)["foo"], opts.__dict__["foo"];
  * any string equal to "foo", in a file that also reads its namespace by a computed name:
    for n in ("foo", "bar"): getattr(opts, n);
  * a flag string "--foo", in a file whose computed name is made from flags:
    getattr(opts, flag[2:].replace("-", "_"));
  * main(**vars(opts)), if main has a parameter foo or is not defined in the same file;
  * "--foo" in sys.argv, or passed to a function together with sys.argv;
  * any of these in a RIFT module that the driver hands its namespace to.
An option with a callback or a custom Action acts when it is parsed, so it is not checked.
Assigning opts.foo, and hasattr(opts, "foo"), are not reads.

An unread option with no entry fails.  An entry fails when its option is no longer declared,
or when the driver itself reads it as an attribute (or literal getattr) of the namespace it
parsed.  The weaker signs above do not make an entry stale: an unrelated edit can add them.

Not covered: options read but not acted on, options with a computed flag name, and option
parsers outside bin/.  The checker counts unsure cases as read, but it can still miss a read;
an INDIRECT entry records one (see the top of inert_options.txt).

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

# Names assumed to hold parsed options even if no assignment from parse_args() is seen.
NAMESPACE_NAMES = {"opts", "args", "options", "my_opts"}
PARSE_CALLS = {"parse_args", "parse_known_args", "parse_intermixed_args",
               "parse_known_intermixed_args"}
DECLARE_CALLS = {"add_argument", "add_option"}
COPY_CALLS = {"copy", "deepcopy"}
FUNCTIONS = (ast.FunctionDef, ast.AsyncFunctionDef)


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
        if isinstance(node, FUNCTIONS):
            scope = node.name
        if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                and node.func.attr in DECLARE_CALLS):
            flags = [a.value for a in node.args
                     if isinstance(a, ast.Constant) and isinstance(a.value, str)]
            kw = {k.arg: k.value.value for k in node.keywords
                  if isinstance(k.value, ast.Constant)}
            # A callback or custom Action acts by itself; a computed dest or **kwargs is unsure.
            opaque = any(k.arg is None or k.arg in ("action", "dest") and k.arg not in kw
                         and not (_dotted(k.value) or "").endswith("BooleanOptionalAction")
                         for k in node.keywords)
            if flags and not opaque and kw.get("action") not in ("help", "version", "callback"):
                name = next((x for x in flags if x.startswith("--")), flags[0])
                dest = kw.get("dest") or name.lstrip("-").replace("-", "_")
                if dest != "==SUPPRESS==":
                    out.append((scope, dest, name, node.lineno))
        for child in ast.iter_child_nodes(node):
            visit(child, scope)

    visit(tree, "")
    return out


class _Namespace:
    """The expressions in one file that hold the parsed options."""

    def __init__(self, tree, names=(), follow_calls=False):
        self.names = set(names)
        self.returners = set()       # functions that return the namespace
        nodes = list(ast.walk(tree))
        functions = {}
        for n in nodes:
            if isinstance(n, FUNCTIONS):
                functions.setdefault(n.name, []).append(n)
        size = -1
        while size != len(self.names) + len(self.returners):
            size = len(self.names) + len(self.returners)
            for n in nodes:
                if isinstance(n, (ast.Assign, ast.AnnAssign, ast.NamedExpr)):
                    if n.value is not None and self.holds(n.value):
                        for target in getattr(n, "targets", None) or [n.target]:
                            self._bind(target)
                elif isinstance(n, FUNCTIONS):
                    if any(isinstance(r, ast.Return) and r.value is not None
                           and self.holds(r.value) for r in ast.walk(n)):
                        self.returners.add(n.name)
                elif follow_calls and isinstance(n, ast.Call):
                    for f in functions.get(_call_name(n), ()):
                        self._bind_parameters(n, f.args)

    def _bind(self, target):
        if isinstance(target, (ast.Tuple, ast.List)) and target.elts:
            target = target.elts[0]              # opts, rest = parser.parse_known_args()
        name = _dotted(target)
        if name:
            self.names.add(name)

    def _bind_parameters(self, call, spec):
        params = [a.arg for a in getattr(spec, "posonlyargs", []) + spec.args]
        if isinstance(call.func, ast.Attribute) and params[:1] in (["self"], ["cls"]):
            params = params[1:]
        self.names.update(p for p, a in zip(params, call.args) if self.holds(a))
        self.names.update(k.arg for k in call.keywords if k.arg and self.holds(k.value))

    def holds(self, node):
        if isinstance(node, ast.Subscript):      # parse_known_args()[0]
            index = getattr(node.slice, "value", node.slice)
            return getattr(index, "value", index) == 0 and self.holds(node.value)
        if isinstance(node, ast.IfExp):
            return self.holds(node.body) or self.holds(node.orelse)
        if isinstance(node, ast.BoolOp):
            return any(self.holds(v) for v in node.values)
        if isinstance(node, ast.NamedExpr):
            return self.holds(node.value)
        if isinstance(node, ast.Tuple):          # return opts, rest
            return bool(node.elts) and self.holds(node.elts[0])
        if isinstance(node, ast.Call):
            name = _call_name(node)
            return (name in PARSE_CALLS or name in self.returners
                    or name in COPY_CALLS and any(self.holds(a) for a in node.args)
                    or name == "Namespace" and any(k.arg is None and self.as_dict(k.value)
                                                   for k in node.keywords))
        return _dotted(node) in self.names

    def as_dict(self, node):                     # vars(opts) or opts.__dict__
        if isinstance(node, ast.Call):
            return _call_name(node) == "vars" and bool(node.args) and self.holds(node.args[0])
        return (isinstance(node, ast.Attribute) and node.attr == "__dict__"
                and self.holds(node.value))


def _direct_reads(tree, ns):
    """{dest: line} of attribute loads and literal getattr on a namespace."""
    out = {}
    for node in ast.walk(tree):
        if (isinstance(node, ast.Attribute) and isinstance(node.ctx, ast.Load)
                and ns.holds(node.value)):
            out.setdefault(node.attr, node.lineno)
        elif (isinstance(node, ast.Call) and _call_name(node) == "getattr" and len(node.args) > 1
                and ns.holds(node.args[0]) and isinstance(node.args[1], ast.Constant)):
            out.setdefault(node.args[1].value, node.lineno)
    return out


class Everything(set):
    """Stands for 'any of the options may be read'."""

    def __contains__(self, item):
        return True


def possible_reads(tree):
    """(names that may be read here, the namespace is handed to other code)."""
    ns = _Namespace(tree, NAMESPACE_NAMES, follow_calls=True)
    found, strings = set(_direct_reads(tree, ns)), set()
    computed = from_flags = handoff = False
    parameters = {}
    for node in ast.walk(tree):
        if isinstance(node, FUNCTIONS):
            names = {a.arg for a in node.args.args + node.args.kwonlyargs}
            parameters.setdefault(node.name, set()).update(names)
        elif isinstance(node, ast.ClassDef):
            for f in node.body:
                if isinstance(f, FUNCTIONS) and f.name == "__init__":
                    parameters[node.name] = {a.arg for a in f.args.args + f.args.kwonlyargs}

    declaring = set()            # strings that belong to the declaration are not reads
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            name = _call_name(node)
            if name in DECLARE_CALLS or name in ("hasattr", "setattr"):
                declaring.update(id(x) for x in ast.walk(node))
    for node in ast.walk(tree):
        if isinstance(node, (ast.Call, ast.Compare)):
            parts = list(ast.iter_child_nodes(node))
            if any(_dotted(x) == "sys.argv" for p in parts for x in ast.walk(p)):
                found.update(p.value[2:].replace("-", "_") for p in parts
                             if isinstance(p, ast.Constant) and isinstance(p.value, str)
                             and p.value.startswith("--") and id(p) not in declaring)
        if ns.as_dict(node):
            computed = True
        if isinstance(node, ast.Call):
            name = _call_name(node)
            if name == "getattr" and len(node.args) > 1 and ns.holds(node.args[0]):
                if not isinstance(node.args[1], ast.Constant):
                    computed = True
                    from_flags |= any(isinstance(x, ast.Call) and _call_name(x) == "replace"
                                      for x in ast.walk(node.args[1]))
            else:
                passed = list(node.args) + [k.value for k in node.keywords]
                handoff |= any(ns.holds(a) or ns.as_dict(a) for a in passed)
            if (name not in ("Namespace", "dict")
                    and any(k.arg is None and ns.as_dict(k.value) for k in node.keywords)):
                if name not in parameters:
                    return Everything(), handoff
                found |= parameters[name]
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


def scan(repo):
    """What bin/ declares: {(driver, scope, dest): (flag, line, may be read, line of a sure read)}."""
    code = os.path.join(repo, CODE)
    bindir = os.path.join(code, "bin")
    options, modules = {}, {}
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
        sure = _direct_reads(tree, _Namespace(tree))
        maybe, handoff = possible_reads(tree)
        # Nothing to follow if every option may be read already; a union would lose Everything.
        follow = handoff and not isinstance(maybe, Everything)
        todo, seen = _rift_modules(tree, code) if follow else [], set()
        while todo:                              # follow the namespace from module to module
            mod = todo.pop()
            if mod in seen:
                continue
            seen.add(mod)
            if mod not in modules:
                mod_tree = _parse(mod)
                found, onward = possible_reads(mod_tree)
                modules[mod] = found, _rift_modules(mod_tree, code) if onward else []
            found, onward = modules[mod]
            maybe = found if isinstance(found, Everything) else maybe | found
            if isinstance(maybe, Everything):
                break
            todo += onward
        for scope, dest, flag, line in declared_options(tree):
            options.setdefault((driver, scope, dest),
                               (flag, line, dest in maybe or dest in sure, sure.get(dest)))
    return options


def load_baseline(path):
    """[(line number, driver, scope or None, dest or '*', class, reason)] and errors."""
    entries, errors = [], []
    with open(path, encoding="utf-8") as f:
        for i, raw in enumerate(f, 1):
            if not raw.strip() or raw.startswith("#"):
                continue
            parts = raw.split(None, 3)
            if len(parts) < 4 or parts[2] not in CLASSES or "," in parts[1]:
                errors.append("%s:%d: expected '<driver>[::function] <dest>|* %s <reason>'"
                              % (BASELINE, i, "|".join(CLASSES)))
                continue
            target, dest, cls, reason = parts
            driver, sep, scope = target.partition("::")
            if dest == "*" and cls != "COMPAT":
                errors.append("%s:%d: only COMPAT may use '*'" % (BASELINE, i))
                continue
            entries.append((i, driver, scope if sep else None, dest, cls, reason.strip()))
    return entries, errors


def _cited_read_exists(repo, reason):
    """The code quoted after via: is still in the file, whatever its quotes and spacing."""
    m = re.search(r"via:(\S+?)::(.+)$", reason)
    if not m:
        return False
    try:
        quoted = ast.unparse(ast.parse(m.group(2).strip()))
        return quoted in ast.unparse(_parse(os.path.join(repo, CODE, m.group(1))))
    except (OSError, SyntaxError):
        return False


NO_READ = """%s/bin/%s:%d: no read of %s (opts.%s) was found.
    If nothing reads it, it has no effect: read it or delete it.
    If it is read in a way this checker cannot see, add this line to %s:
      %s %s INDIRECT via:<file under Code/>::<the code that reads it>
    If it is accepted only for compatibility, use COMPAT and a reason.
    The forms the checker recognises are listed at the top of .travis/test-inert-options.py."""


def check(repo):
    """Problems, as printable strings; empty means the gate passes."""
    options = scan(repo)
    if not options:
        return ["no options found under %s/bin: the scan is broken" % CODE]
    entries, problems = load_baseline(os.path.join(repo, BASELINE))
    covered = set()
    for i, driver, scope, dest, cls, reason in entries:
        where = "%s:%d: %s %s" % (BASELINE, i, driver, dest)
        declared = {k for k in options if k[0] == driver and scope in (None, k[1])
                    and dest in ("*", k[2])}
        live = {k for k in declared if options[k][3] is None}
        if dest != "*" and live & covered:
            problems.append("%s: already listed above" % where)
        covered |= live
        if not declared:
            problems.append("%s: no longer declared; delete this line" % where)
        elif not live:
            line = options[min(declared)][3]
            problems.append("%s: the driver reads it now (line %d); delete this line"
                            % (where, line))
        elif cls == "INDIRECT" and not _cited_read_exists(repo, reason):
            problems.append("%s: INDIRECT needs 'via:<file under Code/>::<the code that reads "
                            "it>', and that code must still be there" % where)
    for key in sorted(k for k in options if not options[k][2] and k not in covered):
        flag, line = options[key][:2]
        problems.append(NO_READ % (CODE, key[0], line, flag, key[2], BASELINE, key[0], key[2]))
    return problems


def main(argv):
    if argv == ["--list"]:
        for (driver, scope, dest), (flag, line, maybe, _) in sorted(scan(REPO).items()):
            if not maybe:
                print("%s%s:%d %s %s" % (
                    driver, "::" + scope if scope else "", line, dest, flag))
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
