from __future__ import annotations

from fastapi import APIRouter, WebSocket, WebSocketDisconnect

from replay_engine.app.api.serialization import serialize_stream_message
from replay_engine.app.core.errors import ReplayEngineError

router = APIRouter(tags=["replays"])


@router.websocket("/replays/{replay_id}/stream")
async def replay_stream(websocket: WebSocket, replay_id: str) -> None:
    manager = websocket.app.state.manager
    try:
        session = manager.get(replay_id)
    except ReplayEngineError:
        await websocket.close(code=4404, reason="Replay not found")
        return
    await websocket.accept()
    subscriber_id, queue = await session.subscribe()
    try:
        while True:
            message = await queue.get()
            await websocket.send_text(serialize_stream_message(message))
    except WebSocketDisconnect:
        pass
    finally:
        session.unsubscribe(subscriber_id)
