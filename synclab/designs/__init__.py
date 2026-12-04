"""The sync designs under test."""

from synclab.designs import (
    causal_length,
    fenced_writer,
    gossip,
    lww_hlc,
    object_log,
    page_shipping,
    raft_pages,
    raft_repair,
    raft_statements,
    server_rebase,
)
from synclab.sim import Design

MODULES = (
    lww_hlc,
    causal_length,
    page_shipping,
    fenced_writer,
    raft_pages,
    raft_statements,
    server_rebase,
    object_log,
    gossip,
    raft_repair,
)
DESIGNS: dict[str, Design] = {module.DESIGN.name: module.DESIGN for module in MODULES}
