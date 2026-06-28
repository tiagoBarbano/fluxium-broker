import asyncio


class Connection:
    def __init__(self, reader, writer):
        self.reader = reader
        self.writer = writer
        self.role = None
        self.worker_id = None
        self.topics = set()
        self.write_queue: "asyncio.Queue[bytes]" = asyncio.Queue()
        self._writer_task = asyncio.create_task(self._writer_loop())

    async def _writer_loop(self):
        try:
            while True:
                data = await self.write_queue.get()
                try:
                    self.writer.write(data)
                    await self.writer.drain()
                except Exception:
                    break
                finally:
                    try:
                        self.write_queue.task_done()
                    except Exception:
                        pass
        except asyncio.CancelledError:
            return

    def enqueue_write(self, data: bytes):
        """Enqueue raw bytes (including size header) to be written by writer loop."""
        try:
            self.write_queue.put_nowait(data)
        except Exception:
            try:
                self.writer.write(data)
            except Exception:
                pass

    async def close(self):
        try:
            if hasattr(self, "_writer_task") and self._writer_task:
                self._writer_task.cancel()
                try:
                    await self._writer_task
                except Exception:
                    pass
        except Exception:
            pass
