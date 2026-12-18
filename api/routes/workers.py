from fastapi import APIRouter
from core.broker import RedisBroker


router = APIRouter(prefix="/workers", tags=["workers"])
broker = RedisBroker()


@router.get("")
def list_workers():
    return broker.list_workers()