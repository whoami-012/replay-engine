from __future__ import annotations

from replay_engine.app.replay.session import StreamMessage


def serialize_stream_message(message: StreamMessage) -> str:
    """JSON transport boundary; replaceable by a Protobuf serializer later."""
    return message.model_dump_json()
