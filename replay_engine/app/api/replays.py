from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, status

from replay_engine.app.api.dependencies import manager
from replay_engine.app.models.replay import ReplayCreate, ReplayView, SeekRequest
from replay_engine.app.replay.manager import ReplayManager

router = APIRouter(prefix="/replays", tags=["replays"])
ManagerDep = Annotated[ReplayManager, Depends(manager)]


@router.post("", status_code=status.HTTP_201_CREATED)
async def create_replay(body: ReplayCreate, service: ManagerDep) -> ReplayView:
    return (await service.create(body)).view()


@router.get("")
async def list_replays(service: ManagerDep) -> list[ReplayView]:
    return service.list()


@router.get("/{replay_id}")
async def get_replay(replay_id: str, service: ManagerDep) -> ReplayView:
    return service.get(replay_id).view()


@router.post("/{replay_id}/start", status_code=status.HTTP_202_ACCEPTED)
async def start_replay(replay_id: str, service: ManagerDep) -> ReplayView:
    session = service.get(replay_id)
    await session.start()
    return session.view()


@router.post("/{replay_id}/pause", status_code=status.HTTP_202_ACCEPTED)
async def pause_replay(replay_id: str, service: ManagerDep) -> ReplayView:
    session = service.get(replay_id)
    await session.pause()
    return session.view()


@router.post("/{replay_id}/resume", status_code=status.HTTP_202_ACCEPTED)
async def resume_replay(replay_id: str, service: ManagerDep) -> ReplayView:
    session = service.get(replay_id)
    await session.resume()
    return session.view()


@router.post("/{replay_id}/stop", status_code=status.HTTP_202_ACCEPTED)
async def stop_replay(replay_id: str, service: ManagerDep) -> ReplayView:
    session = service.get(replay_id)
    await session.stop()
    return session.view()


@router.post("/{replay_id}/seek", status_code=status.HTTP_202_ACCEPTED)
async def seek_replay(replay_id: str, body: SeekRequest, service: ManagerDep) -> ReplayView:
    session = service.get(replay_id)
    await session.seek(body.timestamp)
    return session.view()


@router.post("/{replay_id}/step", status_code=status.HTTP_202_ACCEPTED)
async def step_replay(replay_id: str, service: ManagerDep) -> ReplayView:
    session = service.get(replay_id)
    await session.step()
    return session.view()
