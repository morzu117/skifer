"""Closed expression language for aggregate-first metrics."""
from dataclasses import dataclass
from decimal import Decimal
import re


_TOKEN = re.compile(r"[A-Za-z_][A-Za-z_0-9]*|[0-9]+(?:\.[0-9]+)?|[-+*/(),]|\s+", re.ASCII)
_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z_0-9]*", re.ASCII)


@dataclass(frozen=True)
class Expr:
    op: str
    value: str = ""
    args: tuple = ()

    def names(self):
        if self.op == "name":
            yield self.value
        for arg in self.args:
            yield from arg.names()

    def render(self, component):
        if self.op == "name":
            return component(self.value)
        if self.op == "number":
            return self.value
        if self.op in ("negate", "positive"):
            sign = "-" if self.op == "negate" else "+"
            return f"({sign}{self.args[0].render(component)})"
        left, right = (arg.render(component) for arg in self.args)
        if self.op == "NULLIF":
            return f"NULLIF({left}, 0)"
        if self.op == "COALESCE":
            return f"{self.op}({left}, {right})"
        if self.op == "/":
            left = f"CAST({left} AS DOUBLE)"
        return f"({left} {self.op} {right})"


class Parser:
    def __init__(self, expression):
        self.tokens = []
        if not isinstance(expression, str):
            raise ValueError("derived metric requires an expr string")
        index = 0
        while index < len(expression):
            match = _TOKEN.match(expression, index)
            if match is None:
                raise ValueError("invalid derived metric token")
            index = match.end()
            if not match[0].isspace():
                self.tokens.append(match[0])
        self.tokens.append(None)
        self.index = 0

    @property
    def current(self):
        return self.tokens[self.index]

    def take(self, expected):
        if self.current != expected:
            raise ValueError(f"derived metric expected {expected}")
        self.index += 1

    def number(self):
        negative = self.current == "-"
        if self.current in ("-", "+"):
            self.take(self.current)
        token = self.current
        if not token or not token[0].isdigit():
            raise ValueError("derived metric expected a numeric literal")
        self.take(token)
        return Expr("number", ("-" if negative else "") + format(Decimal(token), "f"))

    def atom(self):
        token = self.current
        if token in ("+", "-"):
            self.take(token)
            return Expr("negate" if token == "-" else "positive", args=(self.atom(),))
        if token == "(":
            self.take("(")
            node = self.expression()
            self.take(")")
            return node
        if token and _IDENTIFIER.fullmatch(token):
            self.take(token)
            if self.current != "(":
                return Expr("name", token)
            function = token.upper()
            if function not in ("NULLIF", "COALESCE"):
                raise ValueError("unknown derived metric function")
            self.take("(")
            value = self.expression()
            self.take(",")
            literal = self.number()
            self.take(")")
            if function == "NULLIF" and Decimal(literal.value) != 0:
                raise ValueError("derived NULLIF requires zero")
            return Expr(function, args=(value, literal))
        return self.number()

    def expression(self, precedence=0):
        left = self.atom()
        priorities = {"+": 1, "-": 1, "*": 2, "/": 2}
        while priorities.get(self.current, 0) > precedence:
            op = self.current
            self.take(op)
            right = self.expression(priorities[op])
            left = Expr(op, args=(left, right))
        return left

    def parse(self):
        try:
            root = self.expression()
            self.take(None)
            return root
        except RecursionError:
            raise ValueError("derived metric expression too deeply nested") from None


def definitions(metrics):
    """Validate all derived definitions before the model can enter the cache."""
    trees = {}
    if not any(m.get("type") == "derived" for m in metrics if isinstance(m, dict)):
        return trees
    by_name = {}
    for m in metrics:
        name = m.get("name") if isinstance(m, dict) else None
        if not isinstance(name, str) or not _IDENTIFIER.fullmatch(name) or name in by_name:
            raise ValueError("derived model requires unique simple metric identifiers")
        by_name[name] = m
        if m.get("type") == "derived":
            if set(m) & {"sql", "filters", "additivity", "non_additive_dimensions"}:
                raise ValueError(f"derived metric {name} inherits SQL and service restrictions from components")
            trees[name] = Parser(m.get("expr")).parse()

    def visit(name, path):
        if name not in by_name:
            raise ValueError(f"unknown derived metric component {name}")
        if name not in trees:
            return
        if name in path:
            raise ValueError(f"derived metric cycle at {name}")
        if len(path) >= 4:
            raise ValueError(f"derived metric depth exceeds 4 at {name}")
        for child in set(trees[name].names()):
            visit(child, (*path, name))

    for name in trees:
        visit(name, ())
    return trees


def components(name, trees):
    """Return all transitive component names once, in expression order."""
    seen = {}
    def visit(current):
        if current not in trees:
            return
        for child in trees[current].names():
            if child not in seen:
                seen[child] = None
                visit(child)
    visit(name)
    return tuple(seen)
