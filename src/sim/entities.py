from dataclasses import dataclass
from typing import Optional


@dataclass
class Request:
    source_id: int
    seq: int
    created_at: float
    buffer_entered_at: Optional[float] = None
    service_started_at: Optional[float] = None
    service_finished_at: Optional[float] = None


@dataclass
class Device:
    device_id: int
    current_request: Optional[Request] = None
    busy_until: float = 0.0

    @property
    def is_free(self) -> bool:
        return self.current_request is None


@dataclass(order=True)
class Event:
    time: float
    event_type: str   # GEN, FREE, STOP
    source_id: int = 0
    device_id: int = 0
    seq: int = 0