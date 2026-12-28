"""Bounded accounting tests; these are separate from the core manifest."""
import os
from pathlib import Path
import re
import subprocess
import sys

import pytest

import core_unit_collection as collection


@pytest.fixture
def manifest(tmp_path):
    files=['test_a.py','sub/test_b.py']
    (tmp_path/'sub').mkdir()
    for name in files:(tmp_path/name).write_text('')
    return files


def test_exact_files_classes_parameters_and_shortened_rootpath(tmp_path,manifest):
    nodeids=['test_a.py::TestClass::test_method[param::value]',
             r'test_a.py::test_regex[\n]', 'sub/test_b.py::test_plain']
    assert collection.count_nodeids(manifest,nodeids,tmp_path,tmp_path)=={
        'test_a.py':2,'sub/test_b.py':1}
    assert collection.count_nodeids([manifest[1]],['test_b.py::test_plain'],tmp_path/'sub',tmp_path)=={manifest[1]:1}


def test_absent_file_is_counted_zero_not_omitted(tmp_path,manifest):
    assert collection.count_nodeids(manifest,['test_a.py::test_one'],tmp_path,tmp_path)=={
        'test_a.py':1,'sub/test_b.py':0}


@pytest.mark.parametrize('nodeids',[
    [],['test_a.py'],['test_a.py::'],['::test'],['../test_a.py::test'],
    ['/test_a.py::test'],['test_a.py::test\nspoof'],['test_a.py::test','test_a.py::test'],
    ['sub\\test_b.py::test'],[None],['unlisted.py::test'],
])
def test_malformed_outside_empty_and_duplicate_nodeids_fail_closed(tmp_path,manifest,nodeids):
    (tmp_path/'unlisted.py').write_text('')
    with pytest.raises((ValueError,OSError)):
        collection.count_nodeids(manifest,nodeids,tmp_path,tmp_path)


def test_duplicate_manifest_alias_empty_or_unsafe_manifest_refuses(tmp_path,manifest):
    for files in [[],[manifest[0],str(tmp_path/manifest[0])],[manifest[0]+'\t']]:
        with pytest.raises(ValueError):
            collection.count_nodeids(files,['test_a.py::test'],tmp_path,tmp_path)


def invoke(tmp_path,files):
    output=tmp_path/'counts.tsv'
    env=dict(os.environ,PYTEST_DISABLE_PLUGIN_AUTOLOAD='1',PYTHONDONTWRITEBYTECODE='1')
    result=subprocess.run([sys.executable,str(Path(collection.__file__).resolve()),str(output),*files],
                          cwd=tmp_path,env=env,text=True,capture_output=True,timeout=20)
    return result,output


def test_one_joint_real_collection_counts_items_not_warning_stdout(tmp_path):
    (tmp_path/'test_a.py').write_text('''import pytest, warnings
warnings.warn("test_b.py::warning_is_not_a_test")
@pytest.mark.parametrize("x",[1,2])
def test_parameter(x): pass
class TestClass:
 def test_method(self): pass
''')
    (tmp_path/'project_helper.py').write_text('VALUE=42\n')
    (tmp_path/'test_b.py').write_text('import project_helper\ndef test_one(): assert project_helper.VALUE==42\n')
    result,output=invoke(tmp_path,['test_a.py','test_b.py'])
    assert result.returncode==0,result.stdout+result.stderr
    assert 'warning_is_not_a_test' in result.stdout
    assert output.read_text()=='test_a.py\t3\ntest_b.py\t1\n'


@pytest.mark.parametrize('content',[
    'def broken(\n', 'import no_such_core_collection_dependency_123\n',
    'raise RuntimeError("collection failed")\n', '',
])
def test_actual_collection_errors_or_no_tests_never_publish_counts(tmp_path,content):
    (tmp_path/'test_bad.py').write_text(content)
    result,output=invoke(tmp_path,['test_bad.py'])
    assert result.returncode!=0 and not output.exists()


def test_import_skipped_file_remains_zero_for_shell_floor(tmp_path):
    (tmp_path/'test_ok.py').write_text('def test_one(): pass\n')
    (tmp_path/'test_skip.py').write_text('import pytest\npytest.skip("missing dependency",allow_module_level=True)\n')
    result,output=invoke(tmp_path,['test_ok.py','test_skip.py'])
    assert result.returncode==0,result.stdout+result.stderr
    assert output.read_text()=='test_ok.py\t1\ntest_skip.py\t0\n'


SCRIPT = Path(__file__).with_name("test-core-units.sh").resolve()
ENTRY = re.compile(r'^  "\$C/(\S+) (\d+) (\d+)"$', re.MULTILINE)


@pytest.mark.parametrize("name", [
    "test/test_eos_posterior_tempering_kwarg.py",    # named by the gate's skip rule and by this file
    "test/test_noloop_accumulator_shapes.py",        # named by test-q-window-stencil.sh, as an exclusion
])
def test_lines_the_census_would_not_miss_are_present(name):
    """test-ci-roster.py counts these as covered even without a manifest line."""
    assert name in [f for f, _, _ in ENTRY.findall(SCRIPT.read_text())]


@pytest.mark.parametrize("known_skip,new_skip,invalid_metadata,expected_rc", [
    (False, False, None, 0), (True, False, None, 0),
    (False, True, None, 1), (True, True, None, 1),
    (True, False, "reason", 1), (True, False, "classname", 1),
    (False, False, "moved skip", 1),
])
def test_outcome_allowance_requires_named_actual_skip(
        tmp_path, known_skip, new_skip, invalid_metadata, expected_rc):
    """Synthetic accounting replay: subtest passes cannot fund an ordinary skip.

    The scientific suites are not executed. The real shell gate consumes synthetic
    collection counts and JUnit, while its own XML parser and every guard run.
    """
    import xml.etree.ElementTree as ET

    script = SCRIPT
    # The real manifest, with every file reporting exactly the counts it promises.
    entries = [(f, int(t), int(n)) for f, t, n in ENTRY.findall(script.read_text())]
    tests, base_skips = sum(e[1] for e in entries), sum(e[2] for e in entries)
    seed_file = "test/test_eos_posterior_tempering_kwarg.py"
    other = next(f for f, _, n in entries if n == 0)
    xml = tmp_path/"synthetic-outcomes.xml"
    root = ET.Element("testsuites")
    suite = ET.SubElement(root, "testsuite", tests=str(tests+3), failures="0", errors="0",
                          skipped=str(base_skips+int(known_skip)+int(new_skip)))
    moved = invalid_metadata == "moved skip"      # the total is unchanged, the file is not
    for name, count, skips in entries:
        classname = "MonteCarloMarginalizeCode.Code."+name[:-3].replace("/", ".")
        if name == other:
            skips += int(new_skip) + int(moved)
        if moved and name == seed_file:
            skips -= 1
        for k in range(count):
            case = ET.SubElement(suite, "testcase", classname=classname, name="test_%d" % k)
            if k < skips:
                ET.SubElement(case, "skipped", type="pytest.skip", message="synthetic")
        if known_skip and name == seed_file:
            case.set("name", "test_the_argparse_spelling_is_inert_at_the_sampler")
            if invalid_metadata == "classname":
                case.set("classname", "synthetic.not_test_eos_posterior_tempering_kwarg")
            reason = "synthetic wrong reason" if invalid_metadata == "reason" else (
                "cupy importable: run is not bit-reproducible under numpy seeding")
            ET.SubElement(case, "skipped", type="pytest.skip", message=reason)
    ET.ElementTree(root).write(xml)
    stub = tmp_path/"accounting-python"
    stub.write_text("#!"+sys.executable+"\n"+r'''
import os,sys,shutil
from pathlib import Path
args=sys.argv[1:]
if args[0]=='-c':sys.exit(0)
if args[0]=='-':os.execv(sys.executable,[sys.executable,'-I','-S',*args])
if args[0].endswith('core_unit_collection.py'):
    files=args[2:]
    counts=os.environ['SYNTHETIC_COUNTS'].split()
    Path(args[1]).write_text(''.join(name+'\t'+n+'\n' for name,n in zip(files,counts)))
    sys.exit(0)
if args[:2]==['-m','pytest']:
    path=next(a.split('=',1)[1] for a in args if a.startswith('--junit-xml='))
    shutil.copyfile(os.environ['SYNTHETIC_JUNIT'],path)
    sys.exit(0)
raise RuntimeError('unexpected accounting invocation')
''')
    stub.chmod(0o755)
    env = dict(os.environ, RIFT_COREUNIT_PYTHON=str(stub), RIFT_COREUNIT_WORKERS="1",
               SYNTHETIC_JUNIT=str(xml), SYNTHETIC_COUNTS=" ".join(str(e[1]) for e in entries),
               PYTHONNOUSERSITE="1", PYTHONDONTWRITEBYTECODE="1")
    result = subprocess.run(["bash", str(script)], env=env, capture_output=True,
                            text=True, timeout=120)
    assert result.returncode == expected_rc, result.stdout+result.stderr
    if invalid_metadata == "classname":
        assert "belongs to no manifest file" in result.stderr
    elif expected_rc:
        assert "SKIPPED, at most" in result.stderr
    else:
        assert "core unit gate: PASS" in result.stdout


PASSING = "def test_one(): pass\ndef test_two(): pass\n"
SKIPS_ONE = "import pytest\ndef test_one(): pass\ndef test_two(): pytest.skip('lost')\n"
FILES = {"test_a.py": PASSING, "test_b.py": PASSING, "test_c.py": SKIPS_ONE}
MANIFEST = ["test_a.py 2 0", "test_b.py 2 0", "test_c.py 2 1"]


def run_gate(tmp_path, files, manifest, backstop=(6, 5)):
    """Run the real gate, on its real collector and pytest, over a small tree."""
    code = tmp_path/"MonteCarloMarginalizeCode"/"Code"
    (tmp_path/".travis").mkdir()
    code.mkdir(parents=True)
    source = SCRIPT.read_text()
    start = source.index("CORE_UNITS=(\n")
    end = source.index("\n)\n", start)
    source = (source[:start]+"CORE_UNITS=(\n"
              + "\n".join('  "$C/%s"' % line for line in manifest)+source[end:])
    for name, value in zip(("BACKSTOP_TESTS", "BACKSTOP_PASSED"), backstop):
        source, n = re.subn("^"+name+r"=\d+$", "%s=%d" % (name, value), source, flags=re.MULTILINE)
        assert n == 1
    script = tmp_path/".travis"/"test-core-units.sh"
    script.write_text(source)
    (tmp_path/".travis"/"core_unit_collection.py").write_bytes(Path(collection.__file__).read_bytes())
    for name, text in files.items():
        (code/name).write_text(text)
    env = dict(os.environ, RIFT_COREUNIT_PYTHON=sys.executable, RIFT_COREUNIT_WORKERS="1",
               PYTEST_DISABLE_PLUGIN_AUTOLOAD="1", PYTHONDONTWRITEBYTECODE="1")
    return subprocess.run(["bash", str(script)], env=env, capture_output=True, text=True, timeout=120)


def test_gate_passes_on_an_intact_tree(tmp_path):
    result = run_gate(tmp_path, FILES, MANIFEST)
    assert result.returncode == 0, result.stdout+result.stderr
    assert "== manifest: 3 files, 6 tests, at most 1 skipped ==" in result.stdout
    assert "NOTE" not in result.stdout


def test_gate_reports_a_count_left_behind(tmp_path):
    result = run_gate(tmp_path, dict(FILES, **{"test_b.py": PASSING+"def test_three(): pass\n"}), MANIFEST)
    assert result.returncode == 0, result.stdout+result.stderr
    assert "test_b.py collects 3, manifest says 2" in result.stdout


# Another file always gains a test, so a check on the totals alone would miss the loss.
GAIN = PASSING+"def test_three(): pass\n"


@pytest.mark.parametrize("files,manifest,message", [
    pytest.param({"test_a.py": GAIN, "test_b.py": "def test_one(): pass\n"}, MANIFEST,
                 "test_b.py collects 1 tests; requires at least 2", id="deleted test"),
    pytest.param({"test_a.py": GAIN, "test_b.py": ""}, MANIFEST,
                 "test_b.py collects 0 tests", id="emptied file"),
    pytest.param({"test_a.py": GAIN, "test_b.py": "import pytest\npytest.skip('x', allow_module_level=True)\n"},
                 MANIFEST, "test_b.py collects 0 tests", id="module skip"),
    pytest.param({"test_a.py": GAIN, "test_b.py": SKIPS_ONE, "test_c.py": PASSING}, MANIFEST,
                 "test_b.py: 1 SKIPPED, at most 0 allowed", id="skip moved between files"),
    pytest.param({"test_b.py": "import no_such_module\n"}, MANIFEST, "joint collection failed", id="collection error"),
    pytest.param({"test_b.py": "def test_one(): pass\ndef test_two(): assert 0\n"}, MANIFEST,
                 "pytest exited 1", id="failing test"),
    pytest.param({}, MANIFEST[:2]+MANIFEST[1:], "not sorted by path, or names a file twice", id="duplicate line"),
    pytest.param({}, [MANIFEST[1], MANIFEST[0], MANIFEST[2]], "not sorted by path", id="appended out of order"),
    pytest.param({}, [MANIFEST[0], MANIFEST[2]], "a manifest line is missing", id="dropped line"),
    pytest.param({}, MANIFEST+["test_d.py 1 0"], "does not exist", id="missing file"),
    pytest.param({}, [MANIFEST[0], "test_b.py", MANIFEST[2]], "malformed manifest line", id="line without counts"),
    pytest.param({}, [MANIFEST[0], "test_b.py 2 two", MANIFEST[2]], "malformed manifest line", id="non-integer"),
    pytest.param({}, [MANIFEST[0], "test_b.py 0 0", MANIFEST[2]], "malformed manifest line", id="zero floor"),
    pytest.param({}, [MANIFEST[0], "test_b.py 2 2", MANIFEST[2]], "malformed manifest line", id="all may skip"),
])
def test_gate_refuses(tmp_path, files, manifest, message):
    result = run_gate(tmp_path, dict(FILES, **files), manifest)
    assert result.returncode == 1, result.stdout+result.stderr
    assert message in result.stderr, result.stdout+result.stderr
