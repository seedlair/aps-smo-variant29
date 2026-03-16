import heapq
import math
import random
from typing import List, Optional

from src.sim.entities import Request, Device, Event
from src.sim.buffer import RingBuffer


def exp_time(rate: float) -> float:
    u = random.random()
    u = max(u, 1e-12)
    return -math.log(u) / rate


class SMOEngine:
    def __init__(
        self,
        n_sources: int,
        n_devices: int,
        buffer_size: int,
        lambda_rate: float,
        mu_rate: float,
        stop_time: float,
        seed: int = 42,
    ):
        random.seed(seed)

        self.time = 0.0
        self.n_sources = n_sources
        self.lambda_rate = lambda_rate
        self.mu_rate = mu_rate
        self.stop_time = stop_time

        self.devices: List[Device] = [Device(i + 1) for i in range(n_devices)]
        self.buffer = RingBuffer(buffer_size)

        self.events: List[Event] = []
        self.device_ptr = 0  # D2P2: выбор прибора по кругу

        self.generated_count = 0
        self.completed_count = 0
        self.dropped_count = 0

        # Время занятости каждого прибора
        self.device_busy_time = {device.device_id: 0.0 for device in self.devices}

        # Счётчик заявок по источникам
        self.source_seq = {i: 0 for i in range(1, n_sources + 1)}

        self._init_events()

    def _init_events(self):
        for source_id in range(1, self.n_sources + 1):
            first_time = exp_time(self.lambda_rate)
            heapq.heappush(
                self.events,
                Event(time=first_time, event_type="GEN", source_id=source_id)
            )

        heapq.heappush(
            self.events,
            Event(time=self.stop_time, event_type="STOP")
        )

    def _pick_free_device(self) -> Optional[Device]:
        n = len(self.devices)
        for shift in range(n):
            idx = (self.device_ptr + shift) % n
            device = self.devices[idx]
            if device.is_free:
                self.device_ptr = (idx + 1) % n
                return device
        return None

    def _start_service(self, device: Device, request: Request):
        request.service_started_at = self.time
        service_time = exp_time(self.mu_rate)
        self.device_busy_time[device.device_id] += service_time
        request.service_finished_at = self.time + service_time

        device.current_request = request
        device.busy_until = request.service_finished_at

        heapq.heappush(
            self.events,
            Event(
                time=request.service_finished_at,
                event_type="FREE",
                device_id=device.device_id
            )
        )

    def _schedule_next_gen(self, source_id: int):
        next_time = self.time + exp_time(self.lambda_rate)
        if next_time < self.stop_time:
            heapq.heappush(
                self.events,
                Event(time=next_time, event_type="GEN", source_id=source_id)
            )

    def _handle_gen(self, event: Event):
        self.generated_count += 1
        self.source_seq[event.source_id] += 1

        request = Request(
            source_id=event.source_id,
            seq=self.source_seq[event.source_id],
            created_at=self.time,
        )

        self._schedule_next_gen(event.source_id)

        free_device = self._pick_free_device()
        if free_device is not None:
            self._start_service(free_device, request)
            print(f"Заявка S{request.source_id}#{request.seq} сразу пошла на прибор P{free_device.device_id}")
            return

        request.buffer_entered_at = self.time
        action, dropped = self.buffer.put(request)

        if action == "buffered":
            print(f"Заявка S{request.source_id}#{request.seq} помещена в буфер")
        elif action == "replaced":
            self.dropped_count += 1
            print(
                f"Буфер полон. Новая заявка S{request.source_id}#{request.seq} "
                f"вытеснила самую старую S{dropped.source_id}#{dropped.seq}"
            )

    def _handle_free(self, event: Event):
        device = self.devices[event.device_id - 1]

        if device.current_request is not None:
            finished = device.current_request
            self.completed_count += 1
            print(f"Прибор P{device.device_id} завершил обработку заявки S{finished.source_id}#{finished.seq}")

        device.current_request = None
        device.busy_until = 0.0

        if not self.buffer.is_empty():
            next_request = self.buffer.get()
            if next_request is not None:
                free_device = self._pick_free_device()
                if free_device is not None:
                    self._start_service(free_device, next_request)
                    print(
                        f"Из буфера взята заявка S{next_request.source_id}#{next_request.seq} "
                        f"и отправлена на прибор P{free_device.device_id}"
                    )

    def _print_state(self, event: Event):
        print("\n" + "=" * 60)
        print(f"Текущее время: {self.time:.3f}")
        print(f"Текущее событие: {event.event_type}")

        print("\nПриборы:")
        for device in self.devices:
            if device.current_request is None:
                print(f"  P{device.device_id}: свободен")
            else:
                req = device.current_request
                print(f"  P{device.device_id}: занята заявкой S{req.source_id}#{req.seq}")

        print("\nБуфер:")
        for line in self.buffer.snapshot():
            print(" ", line)

        print("\nСтатистика:")
        print(f"  Сгенерировано: {self.generated_count}")
        print(f"  Завершено: {self.completed_count}")
        print(f"  Вытеснено: {self.dropped_count}")
        print("=" * 60)

    def step(self) -> bool:
        if not self.events:
            print("Событий больше нет. Моделирование завершено.")
            return False

        event = heapq.heappop(self.events)
        self.time = event.time

        if event.event_type == "GEN":
            self._handle_gen(event)
        elif event.event_type == "FREE":
            self._handle_free(event)
        elif event.event_type == "STOP":
            print("Достигнуто событие STOP. Новые заявки больше не генерируются.")
        else:
            raise ValueError(f"Неизвестный тип события: {event.event_type}")

        self._print_state(event)
        return True

    def get_final_stats(self):
        total_time = self.time if self.time > 0 else 1.0

        refusal_probability_percent = (
            self.dropped_count / self.generated_count * 100
            if self.generated_count > 0 else 0.0
        )

        device_utilization_percent = {}
        for device in self.devices:
            busy_time = self.device_busy_time[device.device_id]
            utilization = (busy_time / total_time) * 100
            device_utilization_percent[device.device_id] = utilization

        return {
            "total_time": total_time,
            "generated": self.generated_count,
            "completed": self.completed_count,
            "dropped": self.dropped_count,
            "refusal_probability_percent": refusal_probability_percent,
            "device_utilization_percent": device_utilization_percent,
        }