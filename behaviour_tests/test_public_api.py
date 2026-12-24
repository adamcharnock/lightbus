"""The public API: names, signatures and exceptions"""

import json
from pathlib import Path

EXPECTED = Path(__file__).parent / "expected_public_api.json"

DESCRIBE = '''
import enum, importlib, inspect

MODULES = """
lightbus
lightbus.api
lightbus.client
lightbus.client.utilities
lightbus.config
lightbus.creation
lightbus.exceptions
lightbus.hooks
lightbus.internal_apis
lightbus.log
lightbus.message
lightbus.path
lightbus.plugins
lightbus.schema
lightbus.schema.schema
lightbus.serializers
lightbus.transports
lightbus.transports.base
lightbus.transports.redis
lightbus.transports.redis.utilities
lightbus.utilities.async_tools
lightbus.utilities.casting
lightbus.utilities.deforming
lightbus.utilities.django
lightbus.utilities.testing
""".split()

def signature(function):
    """Names, kinds and defaults of parameters. Hints are left out, as they may get better."""
    try:
        parameters = inspect.signature(function).parameters.values()
    except (TypeError, ValueError):
        return "?"
    prefix = {inspect.Parameter.VAR_POSITIONAL: "*", inspect.Parameter.VAR_KEYWORD: "**"}
    result = []
    for p in parameters:
        text = prefix.get(p.kind, "") + p.name
        if p.default is not p.empty:
            default = repr(p.default)
            text += "=" + ("..." if " at 0x" in default else default)
        if p.kind is p.KEYWORD_ONLY and not any(r.startswith("*") for r in result):
            result.append("*")
        result.append(text)
    kind = "async " if inspect.iscoroutinefunction(function) else ""
    return f"{kind}({', '.join(result)})"

def describe(item):
    if not inspect.isclass(item):
        return signature(item) if callable(item) else type(item).__name__
    # Leaves out what is inherited from the standard library, which differs between versions
    ours = [c for c in item.__mro__ if c.__module__.startswith("lightbus.")]
    bases = [c.__name__ for c in item.__mro__[1:-1] if c in ours or issubclass(c, Exception)]
    if issubclass(item, enum.Enum):
        return {"bases": bases, "values": [m.name for m in item]}
    members = {}
    for name, member in sorted({k: v for c in reversed(ours) for k, v in vars(c).items()}.items()):
        member = getattr(member, "__func__", member)
        if name.startswith("_") and name != "__init__" or issubclass(item, BaseException):
            continue
        if inspect.isfunction(member):
            members[name] = signature(member)
        elif isinstance(member, property):
            members[name] = "property"
    return {"bases": bases, "members": members}

result = {}
for module_name in MODULES:
    module = importlib.import_module(module_name)
    result[module_name] = {
        name: describe(item)
        for name, item in sorted(vars(module).items())
        if not name.startswith("_")
        and not inspect.ismodule(item)
        and not hasattr(item, "__origin__")
        and str(getattr(item, "__module__", "")).startswith("lightbus.")
    }
'''


def test_public_api(service):
    """Everything there is stays, with the same parameters. More may be added."""
    found = service.run_client(DESCRIBE)
    expected = json.loads(EXPECTED.read_text())
    missing = []
    for module, names in expected.items():
        for name, description in names.items():
            actual = found.get(module, {}).get(name)
            if isinstance(description, dict) and "members" in description and actual:
                members = actual["members"]
                actual = {**actual, "members": {k: members.get(k) for k in description["members"]}}
            if actual != description:
                missing.append((f"{module}.{name}", description, actual))
    assert not missing
