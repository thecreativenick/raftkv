"""raftkv: a Raft key-value store tested in a deterministic simulator."""

from .linearizability import Op, Result, check, check_key
from .sim import NetworkConfig, NodeContext, Simulator

__version__ = "0.0.1"
__all__ = ["NetworkConfig", "NodeContext", "Op", "Result", "Simulator", "check", "check_key"]
