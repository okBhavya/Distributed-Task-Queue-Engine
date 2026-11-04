class WorkerRunner:
    """Worker process runner that executes task jobs from Redis queues."""

    def __init__(self, queues: list[str], concurrency: int) -> None:
        self.queues = queues
        self.concurrency = concurrency

    async def run(self) -> None:
        pass
