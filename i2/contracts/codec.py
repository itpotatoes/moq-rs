"""Single source of field types for strict Python constructors, JSON and JSON Schema."""
from dataclasses import fields
from enum import StrEnum
from functools import cache
import re
from types import UnionType
from typing import Annotated, Literal, get_args, get_origin, get_type_hints

from i1.common import decode, digest, encode, require

VERSION = "mv.i2.1"
UInt = Annotated[int, 0, 2**64-1]
Positive = Annotated[int, 1, 2**64-1]
Tag = Annotated[str, r"^[a-zA-Z0-9_.:/+-]{1,96}$"]
Run = Annotated[str, r"^[a-f0-9]{16}$"]
Hash = Annotated[str, r"^[a-f0-9]{64}$"]


@cache
def hints(cls):
    return get_type_hints(cls, include_extras=True)


class Model:
    def __post_init__(self):
        for name, annotation in hints(type(self)).items():
            _convert(annotation, getattr(self, name), False)
        self.check()

    def check(self):
        """Additional invariants across fields, also enforced on JSON input."""

    def as_dict(self):
        value = {f.name: _json(getattr(self, f.name)) for f in fields(self)}
        if isinstance(self, Record):
            value["kind"] = self.kind
        return value

    def dumps(self):
        return encode(self.as_dict())

    @classmethod
    def loads(cls, raw: bytes):
        obj = _convert(cls, decode(raw), True)
        require(obj.dumps() == raw, "noncanonical contract JSON")
        return obj

    @property
    def stable_id(self):
        return digest(encode([VERSION, type(self).__name__, self.as_dict()]))


class Record(Model):
    @property
    def kind(self):
        return type(self).__name__


def _json(value):
    if isinstance(value, Model):
        return value.as_dict()
    if isinstance(value, tuple):
        return [_json(x) for x in value]
    if isinstance(value, StrEnum):
        return value.value
    return value


def _convert(t, x, reading):
    origin, args = get_origin(t), get_args(t)
    if origin is UnionType:
        if type(None) in args:
            require(len(args) == 2, "nullable field with ambiguous type")
            return None if x is None else _convert(next(a for a in args if a is not type(None)), x, reading)
        if not reading:
            require(type(x) in args, f"unexpected variant for {t}")
            return x
        require(type(x) is dict, "tagged record required")
        for case in args:
            if x.get("kind") == case.__name__:
                return _convert(case, x, True)
        raise ValueError("unregistered record kind")
    if origin is Annotated:
        if args[0] is int:
            require(type(x) is int and args[1] <= x <= args[2], f"integer outside {args[1:]}")
        else:
            require(type(x) is str and re.fullmatch(args[1], x), "invalid identifier")
    elif origin is Literal:
        require(any(type(x) is type(v) and x == v for v in args), f"expected {args}")
    elif origin is tuple:
        require(type(x) is (list if reading else tuple), "array required")
        return tuple(_convert(args[0], v, reading) for v in x)
    elif reading and issubclass(t, StrEnum):
        require(type(x) is str, "expected enum string")
        return t(x)
    elif reading and issubclass(t, Model):
        require(type(x) is dict, f"expected object for {t.__name__}")
        if issubclass(t, Record):
            require(x.get("kind") == t.__name__, "wrong record kind")
            x = {k: v for k, v in x.items() if k != "kind"}
        require(x.keys() == hints(t).keys(), f"missing or extra fields for {t.__name__}")
        return t(**{k: _convert(a, x[k], True) for k, a in hints(t).items()})
    else:
        require(type(x) is t, f"expected {t}")
    return x


def document(*roots):
    """Draft 2020-12 structural schema. See Model.check for relational checks."""
    definitions = {}

    def node(t):
        origin, args = get_origin(t), get_args(t)
        if origin is UnionType:
            return {"oneOf": [node(a) for a in args]}
        if origin is Annotated:
            if args[0] is int:
                return dict(type="integer", minimum=args[1], maximum=args[2])
            return dict(type="string", pattern=args[1])
        if origin is Literal:
            return {"const": args[0]} if len(args) == 1 else {"enum": list(args)}
        if origin is tuple:
            return dict(type="array", items=node(args[0]))
        if t is type(None) or t is bool:
            return {"type": "null" if t is type(None) else "boolean"}
        name = t.__name__
        if name not in definitions:
            if issubclass(t, StrEnum):
                definitions[name] = {"enum": [v.value for v in t]}
            else:
                props = {k: node(a) for k, a in hints(t).items()}
                if issubclass(t, Record):
                    props["kind"] = {"const": name}
                definitions[name] = dict(type="object", properties=props, required=list(props),
                                         additionalProperties=False)
        return {"$ref": "#/$defs/" + name}

    return {"$schema": "https://json-schema.org/draft/2020-12/schema",
            "$id": "urn:mv:i2:1", "oneOf": [node(cls) for cls in roots], "$defs": definitions}
