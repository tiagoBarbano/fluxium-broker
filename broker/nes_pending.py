import time


class NewPendingRequests:
    
    def __init__(self):
        self.pending = {}

    def register(self, correlation_id, conn, timeout_seconds=5):
        self.pending[correlation_id] = {
            "conn": conn,
            "expires_at": time.monotonic() + timeout_seconds,
        }

    def pop(self, correlation_id):
        entry = self.pending.pop(correlation_id, None)
        return entry["conn"] if entry else None

    def expired(self):
        now = time.monotonic()

        expired = []

        for correlation_id, entry in list(self.pending.items()):
            if entry["expires_at"] <= now:
                expired.append(
                    (
                        correlation_id,
                        entry["conn"],
                    )
                )

        for correlation_id, _ in expired:
            self.pending.pop(correlation_id, None)

        return expired