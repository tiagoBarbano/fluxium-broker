class PendingRequests:

    def __init__(self):
        # mapping: correlation_id -> { 'future': Future, 'conn': Connection }
        self.pending = {}

    def register(self, correlation_id, future, conn=None):
        self.pending[correlation_id] = {"future": future, "conn": conn}

    def set_result(self, correlation_id, payload):
        """Set the future result for a pending request without removing the entry.

        Returns the original connection if present.
        """
        entry = self.pending.get(correlation_id)
        if not entry:
            return None
        fut = entry.get("future")
        if fut and not fut.done():
            fut.set_result(payload)
        return entry.get("conn")

    def pop(self, correlation_id):
        """Remove and return the original connection for a correlation id."""
        entry = self.pending.pop(correlation_id, None)
        if not entry:
            return None
        return entry.get("conn")

    # backward-compatible alias used by tests and older code
    def resolve(self, correlation_id, payload):
        entry = self.pending.pop(correlation_id, None)
        if not entry:
            return None
        fut = entry.get("future")
        if fut and not fut.done():
            fut.set_result(payload)
        return entry.get("conn")