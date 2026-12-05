# Structured test failure summary

`scripts/ci_test_shards.py run-parallel --failure-summary-out ci-test-failures.json`
enables a separate JSON artifact. Without the option, no summary is emitted. Each child
process collects unittest result callbacks; the parent validates the child reports against
an inventory parsed from the test source before running the parts. The summary is never
extracted from console output, logs, tracebacks, or duration artifacts.

Schema version 1 has these fields:

- `schema`: `1`.
- `complete`: whether every part produced a valid report consistent with its exit status.
- `outcome`: `passed` or `failed`, including the existing required-tmux skip gate.
- `forbidden_skips`: a boolean; skip reasons and test IDs are omitted.
- `parts`: entries with a static part name, `complete`, `tests_run` (null if incomplete),
  and `failures`.

Each failure contains only `module`, `test`, and `outcome`. Module names, class names and
test method names must be an allowlisted pair for that specific class. Local inheritance
is resolved in source order only through a single preceding, unambiguous class definition
in the same module, without importing code. Methods from unrelated classes/modules are rejected.
Nested, decorated, duplicate or rebound class bindings are omitted. Class creation is
admitted only without bases, with the standard `unittest.TestCase` root, or with one
preceding passive local base. Unknown/imported/computed bases and multiple inheritance
omit the entire class, including its own methods, and invalidate earlier references.
A simple base name or attribute alone cannot prove that `__init_subclass__`, metaclass
methods or `__mro_entries__` will not execute. Passive classes contain only plain method
definitions, `pass` and string literals; any other body statement omits the entire class.
Special methods also invalidate the class and earlier references because they can execute
during later class creation or discovery. Single and multilevel single inheritance through
passive classes retain proven references. These rules deliberately omit some valid own
and inherited references rather than guessing namespace effects or MRO.
The standard root requires an unaliased `import unittest` with no static rebinding of
that name or direct writes/deletions of `unittest.TestCase`, even when restored later.
Root trust is also invalidated for the remainder of that module by any execution barrier:
imports other than a lone unaliased `import unittest`, assignments, calls and unproven
class creation. Such code may temporarily change the root binding or class namespace
through aliases, `setattr` or a namespace mapping and restore it during discovery.
Later root-based classes, including their local descendants, cannot recover references
from an unchanged final snapshot. This deliberately sacrifices valid late references;
independent clean-module static and inherited controls retain their references.
Ordinary test modules with helper imports may therefore have no test references at all.
In that case the summary provides only validated outcomes, counts and any permitted module
attribution; it cannot identify the failing test. Missing references are not a passing result.
Before importing test modules, the reporter pins the standard TestCase object and its
class namespace. Both public root bindings and that namespace must match before and after
each module's discovery; otherwise that module has no frozen origins. A loaded module
whose `unittest` binding is not the reporter's standard module also has no frozen origins;
a same-spelled attribute on a replacement namespace is insufficient.
At module scope, only plain function definitions (without decorators, defaults or
annotations), class definitions and inert statements preserve preceding class references.
Other statements clear those references; this includes imports, assignments and calls
through `globals()` or `exec()`. Class decorators, keywords, unproven bases
and non-plain class bodies also invalidate references to preceding module classes.
Later passive classes without bases, and their local descendants, can establish references
again; the standard TestCase root remains unproven after a barrier. Modules defining
`load_tests`, `__dir__` or `__getattr__` have no frozen
source origins: discovery can execute these hooks before the freeze, and their namespace
changes cannot promote a replacement class into a source origin.
Each named module must be absent from `sys.modules` immediately before its discovery.
An earlier import could already have replaced its classes: cached modules have no frozen
origins, including valid preloaded modules. This deliberately sacrifices some valid
references. Immediately after that module's discovery, before discovering the next one
and before any fixtures or tests run, the reporter freezes the class objects bound to
these source names. Later imports cannot replace the frozen objects. The file must match the inventoried
source file, and each eligible class must use the ordinary `type` metaclass and have the
matching module and top-level qualified name. A callback must use that exact class object;
matching runtime names alone is insufficient. Same-named imported/dynamic classes remain
unresolved, even if a fixture later binds them to the source name. These objects, metadata
and path comparisons stay in-process and are never serialized.
`test` is `Class.method`,
or null when no static test reference is available (for example a class/module fixture
error or an imported/dynamically generated test class). Fixture attribution follows
unittest's execution context: when it assigns its previous class after setup, the reporter
retains the selected module alongside that class. Class and module teardown callbacks use
this retained module, including generated/nested classes, failed setup, empty intervening
suites and final cleanup. Setup callbacks use the current selected module. Only unittest's
fixed operation prefixes are recognized; class names and exception descriptions do not
establish fixture origin and are never emitted. An unknown fixture context makes the child
report invalid rather than attributing it to the next module. This execution context cannot
authorize a static test reference or establish a runtime test ID.
Outcomes are fixed enums: `failure`, `error`, `unexpected_success`, `subtest_failure`,
and `subtest_error`. Expected failures and skips are not failing result callbacks.

The reporter does not serialize runtime `id()`, string representations, subtest parameters,
exception names/messages, tracebacks, stdout/stderr, paths or environment values. Source
symbols are references for diagnosis, not a reconstruction of runtime test IDs. Existing
console, log, duration and skip outputs retain their existing behavior and access policy;
enabling this artifact grants no access to those outputs.

A missing, malformed, unknown-field, unknown-symbol, or exit-inconsistent child report
makes the summary incomplete and the command nonzero, including when a child exits zero
without reporting. An abruptly terminated parent may leave no summary at all. Absence or
`complete: false` cannot establish that the suite passed or that all failures are known.
The artifact describes only the execution that generated it; it cannot diagnose an older
pipeline retroactively. A complete failed report identifies failing callbacks, not their
root cause or whether a failure is intermittent.

The synthetic controls in `tests/test_ci_test_shards.py` check failure/error/subtest and
fixture callbacks, unexpected success, absence of runtime sentinel payloads, parent
validation, and a real child exiting without a report. A scoped local check is:

```sh
PYTHONPATH=src:tests python3.12 -m unittest -q test_ci_test_shards
```

Rollback removes the explicit option and artifact path from the CI test job through a
reviewed change. This option changes CI reporting only; it does not change installed
runtime versions or authorize a release, installation, or access to existing logs.
