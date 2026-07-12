"""Documented solver provider adapters."""

from .fixture import FixtureSolverProvider, load_fixture_providers
from .remote import RemoteSolverProvider, verified_remote_capabilities

__all__ = [
    "FixtureSolverProvider",
    "RemoteSolverProvider",
    "load_fixture_providers",
    "verified_remote_capabilities",
]
