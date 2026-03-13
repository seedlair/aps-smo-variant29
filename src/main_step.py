from src.sim.engine import SMOEngine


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

    print("Пошаговый режим моделирования")
    print("Нажимай Enter для перехода к следующему событию\n")

    while True:
        user_input = input("Enter -> следующий шаг, q -> выход: ")
        if user_input.lower() == "q":
            break

        has_next = engine.step()
        if not has_next:
            break


if __name__ == "__main__":
    main()