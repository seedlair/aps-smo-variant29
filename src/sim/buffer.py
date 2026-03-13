from typing import Optional, List, Tuple
from src.sim.entities import Request


class RingBuffer:
    def __init__(self, size: int):
        self.size = size
        self.slots: List[Optional[Request]] = [None] * size
        self.put_ptr = 0
        self.get_ptr = 0

    def is_empty(self) -> bool:
        return all(slot is None for slot in self.slots)

    def is_full(self) -> bool:
        return all(slot is not None for slot in self.slots)

    def put(self, request: Request) -> tuple[str, Optional[Request]]:
        """
        Д1ОЗ1: запись по кольцу
        Д1ОО3: если буфер полон, новая выбивает самую старую

        Возвращает:
        ("buffered", None) — если просто положили
        ("replaced", dropped_request) — если вытеснили старую
        """
        if not self.is_full():
            for _ in range(self.size):
                if self.slots[self.put_ptr] is None:
                    self.slots[self.put_ptr] = request
                    self.put_ptr = (self.put_ptr + 1) % self.size
                    return "buffered", None
                self.put_ptr = (self.put_ptr + 1) % self.size

        # Д1ОО3 — удалить самую старую
        oldest_index = None
        oldest_request = None

        for i, req in enumerate(self.slots):
            if req is not None:
                if oldest_request is None or req.created_at < oldest_request.created_at:
                    oldest_request = req
                    oldest_index = i

        if oldest_index is not None:
            dropped = self.slots[oldest_index]
            self.slots[oldest_index] = request
            return "replaced", dropped

        raise RuntimeError("Не удалось обработать буфер")

    def get(self) -> Optional[Request]:
        """
        Д2Б3: выбор заявки из буфера по кольцу
        """
        if self.is_empty():
            return None

        for _ in range(self.size):
            if self.slots[self.get_ptr] is not None:
                req = self.slots[self.get_ptr]
                self.slots[self.get_ptr] = None
                self.get_ptr = (self.get_ptr + 1) % self.size
                return req
            self.get_ptr = (self.get_ptr + 1) % self.size

        return None

    def snapshot(self) -> List[str]:
        result = []
        for i, slot in enumerate(self.slots):
            if slot is None:
                result.append(f"{i}: ---")
            else:
                result.append(f"{i}: S{slot.source_id}#{slot.seq}")
        return result