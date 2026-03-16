from src.sim.engine import SMOEngine


def print_device_table(stats):
    print("\n" + "=" * 72)
    print("ТАБЛИЦА 1. РЕЗУЛЬТАТЫ ПО ПРИБОРАМ")
    print("=" * 72)
    print(f"{'Прибор':<20}{'Степень занятости, %':<25}")
    print("-" * 72)

    for device_id, utilization in stats["device_utilization_percent"].items():
        print(f"{'P' + str(device_id):<20}{utilization:<25.2f}")

    print("=" * 72)


def print_summary_table(stats):
    print("\n" + "=" * 72)
    print("ТАБЛИЦА 2. ОБЩИЕ РЕЗУЛЬТАТЫ МОДЕЛИРОВАНИЯ")
    print("=" * 72)
    print(f"{'Показатель':<45}{'Значение':<20}")
    print("-" * 72)

    print(f"{'Общее время моделирования':<45}{stats['total_time']:.3f}")
    print(f"{'Количество сгенерированных заявок':<45}{stats['generated']}")
    print(f"{'Количество завершённых заявок':<45}{stats['completed']}")
    print(f"{'Количество вытесненных заявок':<45}{stats['dropped']}")
    print(f"{'Вероятность отказа, %':<45}{stats['refusal_probability_percent']:.2f}")

    print("=" * 72)


def main():
    engine = SMOEngine(
        n_sources=3,
        n_devices=2,
        buffer_size=4,
        lambda_rate=0.7,
        mu_rate=0.5,
        stop_time=15.0,
        seed=42,
    )

    while engine.step():
        pass

    stats = engine.get_final_stats()

    print_device_table(stats)
    print_summary_table(stats)


if __name__ == "__main__":
    main()