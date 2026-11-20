"""T2: record contracts; readers and table contracts follow in T3 and T4."""


class ContractHalt(Exception):
    """A contract broke in a way that makes every later step wrong, so the pipeline stops (exit code 1).

    The door raises it for a broken reference file or a file broken as a whole (T3); the zone
    checks raise it for a broken table (T4).
    """
