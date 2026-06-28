import asyncio
import signal


from orchestration import Orchestrator


orchestrator = Orchestrator()


async def main():

    cleanup_task = asyncio.create_task(
        orchestrator.cleanup_loop()
    )

    server = await asyncio.start_server(
        orchestrator.handle,
        host="0.0.0.0",
        port=9100,
        reuse_port=True,
    )

    print(
        "Orchestrator listening :9100"
    )

    stop_event = asyncio.Event()

    loop = asyncio.get_running_loop()

    def stop():
        stop_event.set()

    for sig in (
        signal.SIGINT,
        signal.SIGTERM
    ):
        loop.add_signal_handler(
            sig,
            stop
        )

    await stop_event.wait()

    cleanup_task.cancel()

    server.close()

    await server.wait_closed()
    
if __name__ == "__main__":
    asyncio.run(main())    