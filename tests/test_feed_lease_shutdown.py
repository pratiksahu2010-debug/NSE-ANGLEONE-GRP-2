import asyncio

import main


def test_websocket_client_stops_before_feed_lease_release():
    async def run():
        events = []

        class Client:
            async def stop(self):
                await asyncio.sleep(0)
                events.append("socket_stopped")

        previous = main.app_state.get("websocket_client")
        main.app_state["websocket_client"] = Client()
        try:
            await main._stop_websocket_client()
            events.append("lease_release_next")
            assert events == ["socket_stopped", "lease_release_next"]
            assert main.app_state["websocket_client"] is None
        finally:
            main.app_state["websocket_client"] = previous

    asyncio.run(run())


def test_websocket_stop_failure_does_not_leave_client_reference():
    async def run():
        class BrokenClient:
            async def stop(self):
                raise RuntimeError("simulated close failure")

        previous = main.app_state.get("websocket_client")
        main.app_state["websocket_client"] = BrokenClient()
        try:
            await main._stop_websocket_client()
            assert main.app_state["websocket_client"] is None
        finally:
            main.app_state["websocket_client"] = previous

    asyncio.run(run())
