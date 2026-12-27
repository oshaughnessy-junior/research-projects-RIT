"""Tests for test-inert-options.py on small made-up trees.  The gate itself runs on the real tree."""
import importlib.util
import os
import pathlib
import shutil

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
_spec = importlib.util.spec_from_file_location(
    "inert_options_gate", os.path.join(HERE, "test-inert-options.py"))
gate = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(gate)

HEAD = "#!/usr/bin/env python\nimport argparse\n"
DECLARE = ("parser = argparse.ArgumentParser()\n"
           "parser.add_argument('--used-one')\n"
           "parser.add_argument('--my-flag', action='store_true', help='my_flag')\n")
PARSE = "opts = parser.parse_args()\nprint(opts.used_one)\n"
UNREAD = HEAD + DECLARE + PARSE


def check(tmp_path, driver, baseline="", module=None):
    code = tmp_path / gate.CODE
    (code / "bin").mkdir(parents=True)
    (code / "bin" / "drv").write_text(driver)
    if module is not None:
        (code / "RIFT").mkdir()
        (code / "RIFT" / "helper.py").write_text(module)
    (tmp_path / ".travis").mkdir()
    (tmp_path / gate.BASELINE).write_text(baseline)
    return gate.check(str(tmp_path))


def test_unread_option_fails_and_names_the_line(tmp_path):
    problems = check(tmp_path, UNREAD)
    assert len(problems) == 1
    assert "bin/drv:5: --my-flag" in problems[0]


@pytest.mark.parametrize("tail", [
    "opts.my_flag = True\n",
    "assert hasattr(opts, 'my_flag')\n",
    "P = object()\nprint(P.my_flag)\n",          # another object's attribute
])
def test_these_are_not_reads(tmp_path, tail):
    assert len(check(tmp_path, UNREAD + tail)) == 1


@pytest.mark.parametrize("tail", [
    "print(opts.my_flag)\n",
    "print(getattr(opts, 'my_flag', None))\n",
    "print(vars(opts)['my_flag'])\n",
    "for n in ('my_flag',):\n    print(getattr(opts, n))\n",
    "for f in ('--my-flag',):\n    print(getattr(opts, f[2:].replace('-', '_')))\n",
    "def main(used_one, my_flag):\n    pass\nmain(**vars(opts))\n",
    "def work(args):\n    return args.my_flag\nwork(opts)\n",
])
def test_these_are_reads(tmp_path, tail):
    assert check(tmp_path, UNREAD + tail) == []


def test_read_in_a_rift_module_counts_only_if_the_namespace_goes_there(tmp_path):
    module = "def work(opts):\n    return opts.my_flag\n"
    src = UNREAD.replace("import argparse\n", "import argparse\nfrom RIFT import helper\n")
    assert len(check(tmp_path / "a", src, module=module)) == 1
    assert check(tmp_path / "b", src + "helper.work(opts)\n", module=module) == []


@pytest.mark.parametrize("cls", ["INERT", "COMPAT"])
def test_listed_option_passes(tmp_path, cls):
    assert check(tmp_path, UNREAD, "drv my_flag %s reason\n" % cls) == []


@pytest.mark.parametrize("driver,why", [
    (UNREAD + "print(opts.my_flag)\n", "is read now"),
    (UNREAD.replace("--my-flag", "--used-one"), "is no longer declared"),
])
def test_stale_entry_fails(tmp_path, driver, why):
    problems = check(tmp_path, driver, "drv my_flag INERT reason\n")
    assert len(problems) == 1 and why in problems[0]


def test_star_is_limited_to_its_function_and_goes_stale(tmp_path):
    mirror = "def parse_ile(s):\n    p = argparse.ArgumentParser()\n    p.add_argument('--gpu')\n"
    line = "drv::parse_ile * COMPAT copy\n"
    assert check(tmp_path / "a", HEAD + mirror, line) == []
    problems = check(tmp_path / "b", UNREAD + mirror, line)
    assert len(problems) == 1 and "--my-flag" in problems[0]
    problems = check(tmp_path / "c", UNREAD + "print(opts.my_flag)\n", line)
    assert len(problems) == 1 and "delete this line" in problems[0]


def test_indirect_entry_needs_the_text_it_cites(tmp_path):
    src = UNREAD + "import sys\nprint('--my-flag' in sys.argv)\n"
    good = "drv my_flag INDIRECT via:bin/drv::'--my-flag' in sys.argv\n"
    assert check(tmp_path / "a", src, good) == []
    assert len(check(tmp_path / "b", UNREAD, good)) == 1
    assert len(check(tmp_path / "c", src, "drv my_flag INDIRECT trust me\n")) == 1


@pytest.mark.parametrize("line", ["drv my_flag\n", "drv my_flag MAYBE x\n", "drv * INERT x\n"])
def test_malformed_entry_fails(tmp_path, line):
    assert any("inert_options.txt:1" in p for p in check(tmp_path, UNREAD, line))


def test_empty_scan_fails(tmp_path):
    assert "scan is broken" in check(tmp_path, HEAD)[0]


def test_new_dead_option_in_a_real_driver_fails(tmp_path):
    """The shape of the --lnL-protect-overflow defect, in the driver that had it."""
    repo = pathlib.Path(gate.REPO)
    name = "util_ConstructIntrinsicPosterior_GenericCoordinates.py"
    shutil.copytree(repo / gate.CODE / "bin", tmp_path / gate.CODE / "bin")
    shutil.copytree(repo / gate.CODE / "RIFT", tmp_path / gate.CODE / "RIFT",
                    ignore=lambda d, names: [n for n in names if not n.endswith(".py")
                                             and not os.path.isdir(os.path.join(d, n))])
    (tmp_path / ".travis").mkdir()
    shutil.copy(repo / gate.BASELINE, tmp_path / gate.BASELINE)
    assert gate.check(str(tmp_path)) == []
    driver = tmp_path / gate.CODE / "bin" / name
    text = driver.read_text()
    anchor = 'parser.add_argument("--fname",'
    assert text.count(anchor) == 1
    driver.write_text(text.replace(
        anchor, 'parser.add_argument("--brand-new-knob", action="store_true")\n' + anchor))
    problems = gate.check(str(tmp_path))
    assert len(problems) == 1 and "--brand-new-knob" in problems[0]
