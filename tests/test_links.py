"""A link that goes silent without closing, as when a cable is pulled."""

import asyncio

from common import mesh


class Cable:
    """Passes bytes to another port until it is cut. Nobody is told that it was."""

    def __init__(self, to_port: int) -> None:
        self.to_port = to_port
        self.cut = False

    async def plug_in(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        far_reader, far_writer = await asyncio.open_connection(mesh.HOST, self.to_port)
        there = asyncio.create_task(self.carry(reader, far_writer))
        back = asyncio.create_task(self.carry(far_reader, writer))
        await asyncio.wait({there, back}, return_when=asyncio.FIRST_COMPLETED)
        there.cancel()
        back.cancel()
        writer.close()
        far_writer.close()

    async def carry(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        while data := await reader.read(4096):
            if not self.cut:
                writer.write(data)


def test_a_silent_link_is_noticed_within_seconds(port: int, nats_ports: None) -> None:
    async def robot_sees_player() -> bool:
        monitor = mesh.PORTS["robot"].monitor
        routez = await asyncio.to_thread(mesh.ask_server, monitor, "/routez?subs=1")
        return "player-s1" in mesh.peer_subscriptions(routez)

    async def scenario() -> None:
        cable = Cable(to_port=mesh.PORTS["player"].route)
        async with (
            mesh.nats_server("player", "s1"),
            await asyncio.start_server(cable.plug_in, mesh.HOST, port),
            mesh.nats_server("robot", "s1", seed=f"nats://{mesh.HOST}:{port}"),
        ):
            async with asyncio.timeout(5):
                while not await robot_sees_player():
                    await asyncio.sleep(0.05)
            cable.cut = True
            async with asyncio.timeout(6):  # NATS alone would take over a minute
                while await robot_sees_player():
                    await asyncio.sleep(0.05)

    asyncio.run(scenario())
