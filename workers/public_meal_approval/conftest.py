"""Stub out the heavy ML libraries (detoxify, transformers pull in torch)
so moderator.py can be imported in tests without multi-GB downloads.
The model objects themselves are monkeypatched per-test."""

import sys
import types


def _stub_module(name: str, **attrs) -> None:
    if name in sys.modules:
        return
    module = types.ModuleType(name)
    for key, value in attrs.items():
        setattr(module, key, value)
    sys.modules[name] = module


class _UnavailableDetoxify:
    def __init__(self, *args, **kwargs):
        raise RuntimeError("real Detoxify is not available in unit tests")


def _unavailable_pipeline(*args, **kwargs):
    raise RuntimeError("real transformers pipeline is not available in unit tests")


_stub_module("detoxify", Detoxify=_UnavailableDetoxify)
_stub_module("transformers", pipeline=_unavailable_pipeline)
