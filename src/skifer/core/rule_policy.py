"""Static authoring-policy analysis for project rules and loaders.

The analyzer reads Python source and follows inspectable project helpers without
importing or executing project code.  It is intentionally separate from the
optimization diagnostics in :mod:`skifer.core.rule_analyzer`.
"""

from __future__ import annotations

import ast
import builtins
import inspect
import sys
import textwrap
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

RulePolicyVerdict = Literal["compliant", "rule.raw_sql", "rule.unverifiable"]

_MAX_RESOLUTION_DEPTH = 8
_REGISTRATION_METHODS = {"register_rule", "register_loader"}
_DYNAMIC_CALLS = {"eval", "exec", "__" + "import__"}
_COLUMN_BINARY_NODES = (
    ast.Add,
    ast.Sub,
    ast.Mult,
    ast.Div,
    ast.FloorDiv,
    ast.Mod,
    ast.Pow,
    ast.BitAnd,
    ast.BitOr,
    ast.BitXor,
)


@dataclass(frozen=True)
class RuleVerdict:
    """One static policy verdict for a registered rule or loader."""

    rule: str
    kind: str | None
    verdict: RulePolicyVerdict
    cause: str
    file: str
    line: int
    function: str


@dataclass(frozen=True)
class _ImportRef:
    module: str
    symbol: str | None = None
    level: int = 0


@dataclass
class _Module:
    source: str
    filename: str
    path: Path | None
    tree: ast.Module
    imports: dict[str, _ImportRef]
    functions: dict[str, ast.FunctionDef | ast.AsyncFunctionDef]
    assignments: dict[str, ast.AST]
    line_offset: int = 0


@dataclass(frozen=True)
class _Issue:
    verdict: RulePolicyVerdict
    cause: str


@dataclass(frozen=True)
class _Finding:
    verdict: RuleVerdict
    registration: str
    generated_closure: bool = False
    no_source: bool = False


def analyze_rule_file(
    path: str | Path, *, project_root: str | Path
) -> tuple[RuleVerdict, ...]:
    """Analyze registrations in *path* without importing the file."""

    analyzer = _RulePolicyAnalyzer(Path(project_root))
    return tuple(
        finding.verdict for finding in analyzer.analyze_file_details(Path(path))
    )


def analyze_rule_source(
    source: str,
    *,
    filename: str,
    project_root: str | Path | None = None,
) -> tuple[RuleVerdict, ...]:
    """Analyze registrations in an in-memory Python source string."""

    analyzer = _RulePolicyAnalyzer(Path(project_root) if project_root else None)
    return tuple(
        finding.verdict
        for finding in analyzer.analyze_source_details(source, filename=filename)
    )


def verdict_for_callable(
    func: object,
    *,
    rule_name: str,
    project_root: str | Path | None = None,
) -> RuleVerdict:
    """Return the file-analysis verdict for one already-registered callable."""

    function = getattr(func, "__name__", type(func).__name__)
    try:
        source_file = inspect.getsourcefile(func)
    except (OSError, TypeError):
        source_file = None
    if source_file is None:
        return RuleVerdict(
            rule=rule_name,
            kind=None,
            verdict="rule.unverifiable",
            cause=f"source file is not inspectable for registered callable '{function}'",
            file="<unknown>",
            line=1,
            function=function,
        )

    source_path = Path(source_file)
    function_line = getattr(getattr(func, "__code__", None), "co_firstlineno", 1)
    try:
        source_lines, start_line = inspect.getsourcelines(func)
        parsed = ast.parse(textwrap.dedent("".join(source_lines)))
        function_nodes = (
            node
            for node in ast.walk(parsed)
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
            and node.name == function
        )
        function_node = next(function_nodes, None)
        if function_node is not None:
            function_line = start_line + function_node.lineno - 1
    except (IndentationError, OSError, SyntaxError, TypeError):
        pass

    verdicts = analyze_rule_file(
        source_path,
        project_root=Path(project_root) if project_root else source_path.parent,
    )
    named_at_line = tuple(
        verdict
        for verdict in verdicts
        if verdict.rule == rule_name and verdict.line == function_line
    )
    if len(named_at_line) == 1:
        return named_at_line[0]
    named = tuple(verdict for verdict in verdicts if verdict.rule == rule_name)
    if len(named) == 1:
        return named[0]
    callable_at_line = tuple(
        verdict
        for verdict in verdicts
        if verdict.function == function and verdict.line == function_line
    )
    if len(callable_at_line) == 1:
        return callable_at_line[0]

    return RuleVerdict(
        rule=rule_name,
        kind=None,
        verdict="rule.unverifiable",
        cause=f"registered callable '{function}' is absent from the analyzed source file",
        file=str(source_path),
        line=function_line,
        function=function,
    )


def _analyze_rule_file_details(
    path: str | Path, *, project_root: str | Path
) -> tuple[_Finding, ...]:
    """Return measurement metadata in addition to the public verdict."""

    return _RulePolicyAnalyzer(Path(project_root)).analyze_file_details(Path(path))


class _RulePolicyAnalyzer:
    def __init__(self, project_root: Path | None) -> None:
        self.project_root = project_root.resolve() if project_root else None
        self._module_cache: dict[Path, _Module | None] = {}

    def analyze_file_details(self, path: Path) -> tuple[_Finding, ...]:
        resolved = path.resolve()
        try:
            source = resolved.read_text(encoding="utf-8")
        except (OSError, UnicodeError):
            verdict = RuleVerdict(
                rule=path.stem,
                kind=None,
                verdict="rule.unverifiable",
                cause="source file is not inspectable",
                file=str(path),
                line=1,
                function=path.stem,
            )
            return (_Finding(verdict, "unknown", no_source=True),)
        return self.analyze_source_details(source, filename=str(path))

    def analyze_source_details(
        self, source: str, *, filename: str
    ) -> tuple[_Finding, ...]:
        module = self._parse_module(source, filename=filename)
        if module is None:
            verdict = RuleVerdict(
                rule=Path(filename).stem,
                kind=None,
                verdict="rule.unverifiable",
                cause="source file has invalid Python syntax",
                file=filename,
                line=1,
                function=Path(filename).stem,
            )
            return (_Finding(verdict, "unknown", no_source=True),)

        findings = list(self._registrations(module))
        findings.extend(self._embedded_registrations(module))
        findings.sort(key=lambda finding: (finding.verdict.line, finding.verdict.rule))
        return tuple(findings)

    def _parse_module(
        self,
        source: str,
        *,
        filename: str,
        line_offset: int = 0,
    ) -> _Module | None:
        try:
            tree = ast.parse(source, filename=filename)
        except (SyntaxError, ValueError):
            return None

        imports: dict[str, _ImportRef] = {}
        functions: dict[str, ast.FunctionDef | ast.AsyncFunctionDef] = {}
        assignments: dict[str, ast.AST] = {}
        assignment_counts: dict[str, int] = {}
        for statement in tree.body:
            if isinstance(statement, ast.Import):
                for alias in statement.names:
                    bound = alias.asname or alias.name.split(".", 1)[0]
                    imports[bound] = _ImportRef(alias.name)
            elif isinstance(statement, ast.ImportFrom):
                module_name = statement.module or ""
                for alias in statement.names:
                    bound = alias.asname or alias.name
                    imports[bound] = _ImportRef(
                        module_name, symbol=alias.name, level=statement.level
                    )
            elif isinstance(statement, (ast.FunctionDef, ast.AsyncFunctionDef)):
                functions[statement.name] = statement
            elif isinstance(statement, (ast.Assign, ast.AnnAssign)):
                value = statement.value
                targets = statement.targets if isinstance(statement, ast.Assign) else [statement.target]
                if value is not None:
                    for target in targets:
                        if isinstance(target, ast.Name):
                            assignment_counts[target.id] = (
                                assignment_counts.get(target.id, 0) + 1
                            )
                            if assignment_counts[target.id] == 1:
                                assignments[target.id] = value
                            else:
                                assignments.pop(target.id, None)

        # Registrations often live inside test functions.  Index their local
        # definitions and import aliases too; this remains a source-only lookup.
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    bound = alias.asname or alias.name.split(".", 1)[0]
                    imports.setdefault(bound, _ImportRef(alias.name))
            elif isinstance(node, ast.ImportFrom):
                module_name = node.module or ""
                for alias in node.names:
                    bound = alias.asname or alias.name
                    imports.setdefault(
                        bound,
                        _ImportRef(module_name, symbol=alias.name, level=node.level),
                    )
            elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                functions.setdefault(node.name, node)

        candidate_path = Path(filename)
        path = candidate_path.resolve() if candidate_path.exists() else candidate_path
        return _Module(
            source=source,
            filename=filename,
            path=path,
            tree=tree,
            imports=imports,
            functions=functions,
            assignments=assignments,
            line_offset=line_offset,
        )

    def _registrations(self, module: _Module) -> list[_Finding]:
        findings: list[_Finding] = []
        decorated_nodes: set[int] = set()

        for node in ast.walk(module.tree):
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            for decorator in node.decorator_list:
                registration = self._decorator_registration(decorator, module)
                if registration is None:
                    continue
                decorated_nodes.add(id(node))
                method, configuration = registration
                findings.append(
                    self._finding_for_callable(
                        module,
                        node,
                        method=method,
                        configuration=configuration,
                        registration="decorated",
                    )
                )

        for node in ast.walk(module.tree):
            if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Call):
                continue
            method = self._registration_method(node.func.func, module)
            if method is None or not node.args:
                continue
            target = node.args[0]
            if isinstance(target, (ast.FunctionDef, ast.AsyncFunctionDef)) and id(target) in decorated_nodes:
                continue
            findings.append(
                self._finding_for_target(
                    module,
                    target,
                    method=method,
                    configuration=node.func,
                )
            )
        return findings

    def _embedded_registrations(self, module: _Module) -> list[_Finding]:
        findings: list[_Finding] = []
        parents = {
            child: parent
            for parent in ast.walk(module.tree)
            for child in ast.iter_child_nodes(parent)
        }
        for node in ast.walk(module.tree):
            if not isinstance(node, ast.Constant) or not isinstance(node.value, str):
                continue
            ancestor = parents.get(node)
            dynamically_built = False
            while ancestor is not None:
                if isinstance(ancestor, (ast.JoinedStr, ast.BinOp)):
                    dynamically_built = True
                    break
                ancestor = parents.get(ancestor)
            if dynamically_built:
                continue
            text = node.value
            if "register_rule" not in text and "register_loader" not in text:
                continue
            embedded = self._parse_module(
                textwrap.dedent(text),
                filename=module.filename,
                line_offset=module.line_offset + node.lineno - 1,
            )
            if embedded is not None:
                findings.extend(self._registrations(embedded))
                findings.extend(self._embedded_registrations(embedded))
        return findings

    def _decorator_registration(
        self, decorator: ast.AST, module: _Module
    ) -> tuple[str, ast.Call | None] | None:
        if isinstance(decorator, ast.Call):
            method = self._registration_method(decorator.func, module)
            return (method, decorator) if method else None
        method = self._registration_method(decorator, module)
        return (method, None) if method else None

    def _registration_method(self, node: ast.AST, module: _Module) -> str | None:
        qualified = self._qualified_name(node, module)
        tail = qualified.rsplit(".", 1)[-1] if qualified else ""
        if tail in _REGISTRATION_METHODS:
            return tail
        return None

    def _finding_for_target(
        self,
        module: _Module,
        target: ast.AST,
        *,
        method: str,
        configuration: ast.Call,
    ) -> _Finding:
        resolved = self._resolve_callable(target, module)
        rule_name = self._configured_name(configuration)
        kind = self._configured_kind(configuration, method)

        if resolved is None:
            function = self._display_name(target, module)
            cause = f"no inspectable source for registered callable '{function}'"
            verdict = RuleVerdict(
                rule=rule_name or function,
                kind=kind,
                verdict="rule.unverifiable",
                cause=cause,
                file=module.filename,
                line=module.line_offset + getattr(target, "lineno", 1),
                function=function,
            )
            return _Finding(verdict, "call", generated_closure=False, no_source=True)

        target_module, callable_node, function, generated = resolved
        return self._finding_for_callable(
            target_module,
            callable_node,
            method=method,
            configuration=configuration,
            registration="call",
            rule_name=rule_name,
            kind=kind,
            generated_closure=generated,
        )

    def _finding_for_callable(
        self,
        module: _Module,
        callable_node: ast.FunctionDef | ast.AsyncFunctionDef | ast.Lambda,
        *,
        method: str,
        configuration: ast.Call | None,
        registration: str,
        rule_name: str | None = None,
        kind: str | None = None,
        generated_closure: bool = False,
    ) -> _Finding:
        function = (
            callable_node.name
            if isinstance(callable_node, (ast.FunctionDef, ast.AsyncFunctionDef))
            else "<lambda>"
        )
        final_rule_name = rule_name or self._configured_name(configuration) or function
        final_kind = kind or self._configured_kind(configuration, method)
        issue = self._inspect_callable(
            module,
            callable_node,
            depth=0,
            stack=(),
            bindings={},
        )
        if issue is None:
            verdict_name: RulePolicyVerdict = "compliant"
            cause = (
                "generated closure is statically inspectable"
                if generated_closure
                else "rule body is statically inspectable"
            )
        else:
            verdict_name = issue.verdict
            cause = issue.cause
            if generated_closure:
                cause = f"generated closure: {cause}"

        verdict = RuleVerdict(
            rule=final_rule_name,
            kind=final_kind,
            verdict=verdict_name,
            cause=cause,
            file=module.filename,
            line=module.line_offset + callable_node.lineno,
            function=function,
        )
        return _Finding(
            verdict,
            registration,
            generated_closure=generated_closure,
            no_source=False,
        )

    def _resolve_callable(
        self, node: ast.AST, module: _Module
    ) -> tuple[
        _Module,
        ast.FunctionDef | ast.AsyncFunctionDef | ast.Lambda,
        str,
        bool,
    ] | None:
        if isinstance(node, ast.Lambda):
            return module, node, "<lambda>", False
        if isinstance(node, ast.Name):
            if node.id in module.functions:
                return module, module.functions[node.id], node.id, False
            assignment = module.assignments.get(node.id)
            if isinstance(assignment, ast.Lambda):
                return module, assignment, node.id, False
            imported = self._resolve_imported_function(node, module)
            if imported is not None:
                imported_module, function = imported
                return imported_module, function, function.name, False
            return None
        if isinstance(node, ast.Attribute):
            imported = self._resolve_imported_function(node, module)
            if imported is not None:
                imported_module, function = imported
                return imported_module, function, function.name, False
            return None
        if isinstance(node, ast.Call):
            factory = self._resolve_function_node(node.func, module)
            if factory is None:
                return None
            factory_module, factory_node = factory
            returned = self._returned_callable(factory_node)
            if returned is None:
                return None
            if isinstance(returned, ast.Name):
                nested = next(
                    (
                        child
                        for child in factory_node.body
                        if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef))
                        and child.name == returned.id
                    ),
                    None,
                )
                if nested is not None:
                    return factory_module, nested, nested.name, True
                assigned = self._function_assignment(factory_node, returned.id)
                if isinstance(assigned, ast.Lambda):
                    return factory_module, assigned, returned.id, True
            if isinstance(returned, ast.Lambda):
                return factory_module, returned, "<lambda>", True
        return None

    def _inspect_callable(
        self,
        module: _Module,
        node: ast.FunctionDef | ast.AsyncFunctionDef | ast.Lambda,
        *,
        depth: int,
        stack: tuple[tuple[str, int], ...],
        bindings: dict[str, tuple[ast.AST, _Module]],
    ) -> _Issue | None:
        if depth > _MAX_RESOLUTION_DEPTH:
            return _Issue(
                "rule.unverifiable", "helper resolution depth exceeds 8"
            )
        identity = (module.filename, node.lineno)
        if identity in stack:
            return _Issue("rule.unverifiable", "helper resolution cycle detected")

        env = {
            name: (value, module) for name, value in module.assignments.items()
        }
        env.update(bindings)
        body_nodes: list[ast.AST]
        if isinstance(node, ast.Lambda):
            body_nodes = [node.body]
        else:
            body_nodes = list(node.body)
            local_assignments: dict[str, ast.AST] = {}
            local_assignment_counts: dict[str, int] = {}
            for child in node.body:
                if isinstance(child, (ast.Assign, ast.AnnAssign)):
                    value = child.value
                    targets = child.targets if isinstance(child, ast.Assign) else [child.target]
                    if value is not None:
                        for target in targets:
                            if isinstance(target, ast.Name):
                                local_assignment_counts[target.id] = (
                                    local_assignment_counts.get(target.id, 0) + 1
                                )
                                local_assignments[target.id] = value
            for name, count in local_assignment_counts.items():
                env.pop(name, None)
                if count == 1:
                    env[name] = (local_assignments[name], module)

        raw_issues: list[_Issue] = []
        unverifiable_issues: list[_Issue] = []
        for expression in self._expressions_in_scope(body_nodes):
            issue = self._inspect_reference(expression, module, env=env)
            if issue is None:
                continue
            if issue.verdict == "rule.raw_sql":
                raw_issues.append(issue)
            else:
                unverifiable_issues.append(issue)
        for call in self._calls_in_scope(body_nodes):
            issue = self._inspect_call(
                call,
                module,
                env=env,
                depth=depth,
                stack=stack + (identity,),
            )
            if issue is None:
                continue
            if issue.verdict == "rule.raw_sql":
                raw_issues.append(issue)
            else:
                unverifiable_issues.append(issue)

        if raw_issues:
            return raw_issues[0]
        if unverifiable_issues:
            return unverifiable_issues[0]
        return None

    def _inspect_call(
        self,
        call: ast.Call,
        module: _Module,
        *,
        env: dict[str, tuple[ast.AST, _Module]],
        depth: int,
        stack: tuple[tuple[str, int], ...],
    ) -> _Issue | None:
        qualified = self._qualified_name(call.func, module, env=env)
        tail = (
            call.func.attr
            if isinstance(call.func, ast.Attribute)
            else qualified.rsplit(".", 1)[-1] if qualified else ""
        )

        if tail in _DYNAMIC_CALLS:
            return _Issue("rule.unverifiable", f"dynamic call '{tail}' is not inspectable")
        if tail == "getattr" and (
            len(call.args) < 2
            or not isinstance(call.args[1], ast.Constant)
            or not isinstance(call.args[1].value, str)
        ):
            return _Issue(
                "rule.unverifiable", "dynamic attribute access is not inspectable"
            )
        if qualified == "operator.attrgetter":
            return _Issue(
                "rule.unverifiable", "dynamic attribute access is not inspectable"
            )

        if self._is_pyspark_expr(qualified):
            return _Issue("rule.raw_sql", "raw SQL expression call")
        if tail == "selectExpr":
            return _Issue("rule.raw_sql", "raw SQL DataFrame method 'selectExpr'")
        if tail == "sql" and isinstance(call.func, ast.Attribute):
            return _Issue("rule.raw_sql", "raw SQL execution method 'sql'")
        if tail in {"filter", "where"} and call.args:
            predicate = self._expression_state(call.args[0], module, env, seen=set())
            if predicate == "text":
                return _Issue(
                    "rule.raw_sql", f"text predicate passed to '{tail}'"
                )
            if predicate != "column":
                return _Issue(
                    "rule.unverifiable",
                    f"predicate passed to '{tail}' is not statically resolved",
                )

        helper = self._resolve_function_node(call.func, module)
        if helper is not None:
            helper_module, helper_node = helper
            helper_bindings = self._bind_arguments(
                helper_node, call, caller_module=module
            )
            issue = self._inspect_callable(
                helper_module,
                helper_node,
                depth=depth + 1,
                stack=stack,
                bindings=helper_bindings,
            )
            if issue is not None:
                helper_name = self._display_name(call.func, module)
                return _Issue(
                    issue.verdict,
                    f"via project helper '{helper_name}': {issue.cause}",
                )
            return None

        imported_root = self._imported_root(call.func, module)
        if imported_root is not None:
            root_module = imported_root.module.split(".", 1)[0]
            if root_module == "pyspark" or root_module in sys.stdlib_module_names:
                return None
            name = self._display_name(call.func, module)
            if self._module_path(imported_root, module) is None:
                return _Issue(
                    "rule.unverifiable",
                    f"third-party call '{name}' has no inspectable source",
                )
            return _Issue(
                "rule.unverifiable",
                f"project call '{name}' has no inspectable function body",
            )

        if isinstance(call.func, ast.Name):
            name = call.func.id
            if name in vars(builtins) or name in module.functions:
                return None
            if name in env:
                return _Issue(
                    "rule.unverifiable",
                    f"callable '{name}' is not statically resolved",
                )
            if name not in module.imports:
                return _Issue(
                    "rule.unverifiable",
                    f"call '{name}' has no inspectable source",
                )
        if isinstance(call.func, (ast.Call, ast.Subscript)):
            if self._literal_getattr_attribute(call.func) is not None:
                return None
            return _Issue(
                "rule.unverifiable", "indirect callable target is not statically resolved"
            )
        return None

    def _inspect_reference(
        self,
        node: ast.AST,
        module: _Module,
        *,
        env: dict[str, tuple[ast.AST, _Module]],
        seen: frozenset[tuple[str, str]] = frozenset(),
    ) -> _Issue | None:
        if isinstance(node, ast.Call):
            qualified_call = self._qualified_name(node.func, module, env=env)
            if (
                qualified_call.rsplit(".", 1)[-1] == "getattr"
                and self._literal_getattr_attribute(node) is None
            ):
                return _Issue(
                    "rule.unverifiable",
                    "dynamic attribute access is not inspectable",
                )
            if qualified_call == "operator.attrgetter":
                return _Issue(
                    "rule.unverifiable", "dynamic attribute access is not inspectable"
                )
            if self._literal_getattr_attribute(node) is None:
                return None
        elif isinstance(node, ast.Subscript):
            value = node.value
            if (
                isinstance(value, ast.Call)
                and self._qualified_name(value.func, module, env=env).rsplit(".", 1)[-1]
                == "vars"
            ) or (isinstance(value, ast.Attribute) and value.attr == "__dict__"):
                return _Issue(
                    "rule.unverifiable", "dynamic attribute access is not inspectable"
                )
            return None
        elif not isinstance(node, (ast.Attribute, ast.Name)):
            return None

        if isinstance(node, ast.Name):
            key = (module.filename, node.id)
            bound = env.get(node.id)
            if bound is not None and key not in seen:
                bound_node, bound_module = bound
                for expression in self._expressions_in_scope([bound_node]):
                    issue = self._inspect_reference(
                        expression,
                        bound_module,
                        env=env,
                        seen=seen | {key},
                    )
                    if issue is not None:
                        return issue

        qualified = self._qualified_name(node, module, env=env)
        tail = qualified.rsplit(".", 1)[-1] if qualified else ""
        if self._is_pyspark_expr(qualified):
            return _Issue("rule.raw_sql", "raw SQL expression reference")
        if tail in {"selectExpr", "sql"} and isinstance(
            node, (ast.Attribute, ast.Call)
        ):
            return _Issue(
                "rule.raw_sql", f"raw SQL callable reference '{tail}'"
            )
        return None

    def _expression_state(
        self,
        node: ast.AST,
        module: _Module,
        env: dict[str, tuple[ast.AST, _Module]],
        *,
        seen: set[tuple[str, str]],
    ) -> Literal["column", "text", "unknown"]:
        if isinstance(node, (ast.Constant, ast.JoinedStr)):
            return "text" if isinstance(node, ast.JoinedStr) or isinstance(node.value, str) else "unknown"
        if isinstance(node, ast.Name):
            key = (module.filename, node.id)
            if key in seen:
                return "unknown"
            bound = env.get(node.id)
            if bound is None:
                return "unknown"
            bound_node, bound_module = bound
            return self._expression_state(
                bound_node, bound_module, env, seen=seen | {key}
            )
        if isinstance(node, ast.Subscript):
            return "column"
        if isinstance(node, ast.Compare):
            values = [node.left, *node.comparators]
            states = [
                self._expression_state(value, module, env, seen=seen)
                for value in values
            ]
            return "column" if "column" in states else "unknown"
        if isinstance(node, ast.BinOp) and isinstance(node.op, _COLUMN_BINARY_NODES):
            left = self._expression_state(node.left, module, env, seen=seen)
            right = self._expression_state(node.right, module, env, seen=seen)
            return "column" if "column" in {left, right} else "unknown"
        if isinstance(node, (ast.BoolOp, ast.UnaryOp)):
            values = node.values if isinstance(node, ast.BoolOp) else [node.operand]
            states = [
                self._expression_state(value, module, env, seen=seen)
                for value in values
            ]
            return "column" if "column" in states else "unknown"
        if isinstance(node, ast.Call):
            qualified = self._qualified_name(node.func, module, env=env)
            if qualified == "pyspark.sql.functions" or qualified.startswith(
                "pyspark.sql.functions."
            ):
                return "column"
            if isinstance(node.func, ast.Attribute):
                receiver = self._expression_state(
                    node.func.value, module, env, seen=seen
                )
                if receiver == "column":
                    return "column"
        return "unknown"

    def _resolve_function_node(
        self, node: ast.AST, module: _Module
    ) -> tuple[_Module, ast.FunctionDef | ast.AsyncFunctionDef] | None:
        if isinstance(node, ast.Name) and node.id in module.functions:
            return module, module.functions[node.id]
        return self._resolve_imported_function(node, module)

    def _resolve_imported_function(
        self, node: ast.AST, module: _Module
    ) -> tuple[_Module, ast.FunctionDef | ast.AsyncFunctionDef] | None:
        parts = self._attribute_parts(node)
        if not parts:
            return None
        reference = module.imports.get(parts[0])
        if reference is None:
            return None

        symbol_parts: list[str] = []
        if reference.symbol:
            symbol_parts.append(reference.symbol)
        symbol_parts.extend(parts[1:])
        if not symbol_parts:
            return None
        function_name = symbol_parts[-1]
        module_suffix = symbol_parts[:-1]
        adjusted = _ImportRef(
            ".".join(filter(None, [reference.module, *module_suffix])),
            level=reference.level,
        )
        path = self._module_path(adjusted, module)
        if path is None:
            return None
        imported_module = self._load_module(path)
        if imported_module is None:
            return None
        function = imported_module.functions.get(function_name)
        if function is None:
            return None
        return imported_module, function

    def _load_module(self, path: Path) -> _Module | None:
        resolved = path.resolve()
        if resolved in self._module_cache:
            return self._module_cache[resolved]
        try:
            source = resolved.read_text(encoding="utf-8")
        except (OSError, UnicodeError):
            self._module_cache[resolved] = None
            return None
        module = self._parse_module(source, filename=str(resolved))
        self._module_cache[resolved] = module
        return module

    def _module_path(self, reference: _ImportRef, current: _Module) -> Path | None:
        if self.project_root is None:
            return None
        pieces = [piece for piece in reference.module.split(".") if piece]
        candidates: list[Path] = []
        if reference.level:
            base = (current.path or Path(current.filename)).parent
            for _ in range(max(0, reference.level - 1)):
                base = base.parent
            candidates.extend(self._path_candidates(base.joinpath(*pieces)))
        else:
            candidates.extend(
                self._path_candidates(self.project_root.joinpath(*pieces))
            )
            candidates.extend(
                self._path_candidates(self.project_root.joinpath("src", *pieces))
            )
        for candidate in candidates:
            try:
                candidate.resolve().relative_to(self.project_root)
            except ValueError:
                continue
            if candidate.is_file():
                return candidate
        return None

    @staticmethod
    def _path_candidates(base: Path) -> tuple[Path, Path]:
        return base.with_suffix(".py"), base / "__init__.py"

    @staticmethod
    def _returned_callable(
        function: ast.FunctionDef | ast.AsyncFunctionDef,
    ) -> ast.AST | None:
        for statement in function.body:
            if isinstance(statement, ast.Return):
                return statement.value
        return None

    @staticmethod
    def _function_assignment(
        function: ast.FunctionDef | ast.AsyncFunctionDef, name: str
    ) -> ast.AST | None:
        for statement in function.body:
            if isinstance(statement, ast.Assign):
                if any(
                    isinstance(target, ast.Name) and target.id == name
                    for target in statement.targets
                ):
                    return statement.value
        return None

    @staticmethod
    def _bind_arguments(
        function: ast.FunctionDef | ast.AsyncFunctionDef,
        call: ast.Call,
        *,
        caller_module: _Module,
    ) -> dict[str, tuple[ast.AST, _Module]]:
        bindings: dict[str, tuple[ast.AST, _Module]] = {}
        positional = [*function.args.posonlyargs, *function.args.args]
        for argument, value in zip(positional, call.args):
            bindings[argument.arg] = (value, caller_module)
        for keyword in call.keywords:
            if keyword.arg:
                bindings[keyword.arg] = (keyword.value, caller_module)
        return bindings

    @staticmethod
    def _configured_name(configuration: ast.Call | None) -> str | None:
        if configuration is None:
            return None
        for keyword in configuration.keywords:
            if keyword.arg == "name" and isinstance(keyword.value, ast.Constant):
                return keyword.value.value if isinstance(keyword.value.value, str) else None
        if configuration.args and isinstance(configuration.args[0], ast.Constant):
            value = configuration.args[0].value
            return value if isinstance(value, str) else None
        return None

    @staticmethod
    def _configured_kind(configuration: ast.Call | None, method: str) -> str | None:
        if method == "register_loader":
            return "loader"
        if configuration is None:
            return "projection"
        for keyword in configuration.keywords:
            if keyword.arg == "kind" and isinstance(keyword.value, ast.Constant):
                return keyword.value.value if isinstance(keyword.value.value, str) else None
        return "projection"

    def _qualified_name(
        self,
        node: ast.AST,
        module: _Module,
        *,
        env: dict[str, tuple[ast.AST, _Module]] | None = None,
        seen: frozenset[tuple[str, str]] = frozenset(),
    ) -> str:
        literal_attribute = self._literal_getattr_attribute(node)
        if literal_attribute is not None:
            receiver, attribute = literal_attribute
            prefix = self._qualified_name(
                receiver, module, env=env, seen=seen
            )
            return ".".join(filter(None, [prefix, attribute]))
        if isinstance(node, ast.Name) and env is not None:
            key = (module.filename, node.id)
            bound = env.get(node.id)
            if bound is not None and key not in seen:
                bound_node, bound_module = bound
                return self._qualified_name(
                    bound_node,
                    bound_module,
                    env=env,
                    seen=seen | {key},
                )
        parts = self._attribute_parts(node)
        if not parts:
            return ""
        reference = module.imports.get(parts[0])
        if reference is None:
            return ".".join(parts)
        prefix = reference.module
        if reference.symbol:
            prefix = ".".join(filter(None, [prefix, reference.symbol]))
        return ".".join(filter(None, [prefix, *parts[1:]]))

    @staticmethod
    def _literal_getattr_attribute(node: ast.AST) -> tuple[ast.AST, str] | None:
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "getattr"
            and len(node.args) >= 2
            and isinstance(node.args[1], ast.Constant)
            and isinstance(node.args[1].value, str)
        ):
            return node.args[0], node.args[1].value
        return None

    @staticmethod
    def _attribute_parts(node: ast.AST) -> list[str]:
        if isinstance(node, ast.Name):
            return [node.id]
        if isinstance(node, ast.Attribute):
            prefix = _RulePolicyAnalyzer._attribute_parts(node.value)
            return [*prefix, node.attr] if prefix else []
        return []

    @staticmethod
    def _imported_root(node: ast.AST, module: _Module) -> _ImportRef | None:
        parts = _RulePolicyAnalyzer._attribute_parts(node)
        return module.imports.get(parts[0]) if parts else None

    def _display_name(self, node: ast.AST, module: _Module) -> str:
        qualified = self._qualified_name(node, module)
        if qualified:
            return qualified
        if isinstance(node, ast.Call):
            return self._display_name(node.func, module)
        return type(node).__name__

    @staticmethod
    def _is_pyspark_expr(qualified: str) -> bool:
        return qualified == "pyspark.sql.functions.expr"

    @staticmethod
    def _calls_in_scope(nodes: list[ast.AST]) -> list[ast.Call]:
        calls: list[ast.Call] = []

        class Visitor(ast.NodeVisitor):
            def visit_Call(self, node: ast.Call) -> None:
                calls.append(node)
                self.generic_visit(node)

            def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
                return None

            def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
                return None

            def visit_Lambda(self, node: ast.Lambda) -> None:
                return None

        visitor = Visitor()
        for node in nodes:
            visitor.visit(node)
        return calls

    @staticmethod
    def _expressions_in_scope(nodes: list[ast.AST]) -> list[ast.AST]:
        expressions: list[ast.AST] = []

        class Visitor(ast.NodeVisitor):
            def visit_Attribute(self, node: ast.Attribute) -> None:
                expressions.append(node)
                self.generic_visit(node)

            def visit_Call(self, node: ast.Call) -> None:
                expressions.append(node)
                self.generic_visit(node)

            def visit_Name(self, node: ast.Name) -> None:
                expressions.append(node)

            def visit_Subscript(self, node: ast.Subscript) -> None:
                expressions.append(node)
                self.generic_visit(node)

            def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
                return None

            def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
                return None

            def visit_Lambda(self, node: ast.Lambda) -> None:
                return None

        visitor = Visitor()
        for node in nodes:
            visitor.visit(node)
        return expressions
