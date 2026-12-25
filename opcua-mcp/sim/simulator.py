"""OPC-UA simulator for local development and CI conformance testing.

Not a general-purpose OPC-UA simulator — a fixed fixture for exercising
opcua-mcp specifically. Pairs with topology.yaml in this directory: every
tag_id declared there resolves to a real node below. The last four nodes
aren't declared there: they show how a bad and an old reading come back, and
how siblings with the same display name do.

Usage:
    pip install -r requirements.txt
    python simulator.py [--host 127.0.0.1] [--port 4860] [--large-folder N]

Fixture nodes (namespace index is whatever register_namespace assigns —
printed on startup, expected to be 2 for a fresh server):
    ns=2;s=Pump01.FlowRate        Double  312.7   read-only, historized
    ns=2;s=Pump01.Running         Boolean true    read-only
    ns=2;s=Pump01.SpeedSetpoint   Double  0.0     writable (0-60, matches
                                                   topology.yaml's
                                                   write_permissions entry)
    ns=2;s=Pump01.FailedSensor    Double          status BadSensorFailure
    ns=2;s=Pump01.LastUsable      Double  4.2     status UncertainLastUsableValue
    ns=2;s=MixerA.Speed           Double  1.0     both parents are named "Mixer"
    ns=2;s=MixerB.Level           Double  1.0

FlowRate is historized (asyncua's historize_node_data_change) with a few
seed data points written at startup, so read_tag_history has something real
to return instead of an empty set.
"""

import argparse
import asyncio
from datetime import timedelta, timezone

from asyncua import Server, ua
from asyncua.common.node import Node


async def build_server(
    host: str, port: int, large_folder: int = 0
) -> tuple[Server, Node]:
    server = Server()
    await server.init()
    # No path suffix: opcua-mcp's connect() builds a bare opc.tcp://host:port
    # when given a plain hostname, and the client's endpoint matching (via
    # GetEndpoints discovery) requires this to equal the server's advertised
    # EndpointUrl exactly — a path here would make every connection attempt
    # fail with BadTcpEndpointUrlInvalid.
    server.set_endpoint(f"opc.tcp://{host}:{port}")
    idx = await server.register_namespace("http://fieldworks.example/opcua-sim")
    print(f"registered namespace index: {idx}", flush=True)

    objects = server.get_objects_node()
    pump = await objects.add_object(idx, "Pump01")

    async def add(name: str, value: float | bool) -> Node:
        return await pump.add_variable_with_id(
            ua.NodeId(f"Pump01.{name}", idx),
            ua.QualifiedName(name, idx),
            ua.Variant.from_python(value),
        )

    flow = await add("FlowRate", 312.7)
    await add("Running", True)
    setpoint = await add("SpeedSetpoint", 0.0)
    await setpoint.set_writable()

    for name, value, status in (
        ("FailedSensor", 0.0, ua.StatusCodes.BadSensorFailure),
        ("LastUsable", 4.2, ua.StatusCodes.UncertainLastUsableValue),
    ):
        node = await add(name, value)
        await node.write_data_value(
            ua.DataValue(
                ua.Variant.from_python(value),
                ua.StatusCode(status),
                SourceTimestamp=ua.DateTime(2026, 1, 1, tzinfo=timezone.utc),
            )
        )

    # OPC-UA lets siblings share a display name, and lets a parent link to the
    # same node twice.
    mixers = await objects.add_folder(idx, "Mixers")
    for node_id, tag in (("MixerA", "Speed"), ("MixerB", "Level")):
        mixer = await mixers.add_object_with_id(
            ua.NodeId(node_id, idx), ua.QualifiedName("Mixer", idx)
        )
        await mixer.add_variable_with_id(
            ua.NodeId(f"{node_id}.{tag}", idx),
            ua.QualifiedName(tag, idx),
            ua.Variant.from_python(1.0),
        )
    await mixers.add_reference(
        ua.NodeId("MixerA", idx), ua.NodeId(ua.ObjectIds.HasComponent)
    )

    if large_folder:
        large = await objects.add_folder(idx, "Large")
        for i in range(large_folder):
            await large.add_variable_with_id(
                ua.NodeId(f"Large.{i}", idx),
                ua.QualifiedName(f"Tag{i}", idx),
                ua.Variant.from_python(float(i)),
            )

    await server.historize_node_data_change(flow, period=timedelta(days=1), count=1000)

    return server, flow


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=4860)
    parser.add_argument(
        "--large-folder",
        type=int,
        default=0,
        metavar="N",
        help="add a folder with N tags, to see how large ones are browsed",
    )
    args = parser.parse_args()

    server, flow = await build_server(args.host, args.port, args.large_folder)

    async with server:
        # Seed a few historical data points so read_tag_history has real
        # data to find, not just an empty (but valid) result.
        for value in (310.1, 311.4, 312.7):
            await flow.write_value(value)
            await asyncio.sleep(0.2)

        print(
            f"opcua-mcp simulator listening on opc.tcp://{args.host}:{args.port}",
            flush=True,
        )
        while True:
            await asyncio.sleep(3600)


if __name__ == "__main__":
    asyncio.run(main())
