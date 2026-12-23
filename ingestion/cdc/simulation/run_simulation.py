import time
import argparse
from datetime import datetime

from ingestion.cdc.simulation.generate_orders import generate_orders
from ingestion.cdc.simulation.simulate_delivery import simulate_deliveries


def run_simulation(
    orders_per_cycle=10,
    deliveries_per_cycle=5,
    interval=30,
    max_cycles=5
):

    cycle = 0

    print("=" * 60)
    print("SUPPLYCHAIN - CONTINUOUS CDC SIMULATION")
    print("=" * 60)
    print(f"Orders per cycle     : {orders_per_cycle}")
    print(f"Deliveries per cycle : {deliveries_per_cycle}")
    print(f"Interval             : {interval}s")
    print(f"Maximum cycles       : {max_cycles or 'Unlimited'}")

    try:
        while max_cycles == 0 or cycle < max_cycles:

            cycle += 1

            print("\n" + "=" * 60)
            print(f"CYCLE {cycle}")
            print(f"Timestamp: {datetime.now().isoformat()}")
            print("=" * 60)

            generate_orders(
                n_orders=orders_per_cycle
            )

            simulate_deliveries(
                n_orders=deliveries_per_cycle,
                late_probability=0.20
            )

            print(f"\nCycle {cycle}: SUCCESS")

            if max_cycles and cycle >= max_cycles:
                break

            print(f"Waiting {interval} seconds...")
            time.sleep(interval)

    except KeyboardInterrupt:
        print("\nSimulation stopped by user.")

    finally:
        print("\n" + "=" * 60)
        print("SIMULATION FINISHED")
        print("=" * 60)


if __name__ == "__main__":

    parser = argparse.ArgumentParser(
        description="SupplyChain CDC Simulator"
    )

    parser.add_argument("--orders", type=int, default=10)
    parser.add_argument("--deliveries", type=int, default=5)
    parser.add_argument("--interval", type=int, default=30)
    parser.add_argument("--cycles", type=int, default=5)

    args = parser.parse_args()

    if (
        args.orders < 1
        or args.deliveries < 1
        or args.interval < 1
        or args.cycles < 0
    ):
        parser.error("Invalid simulation parameters")

    run_simulation(
        orders_per_cycle=args.orders,
        deliveries_per_cycle=args.deliveries,
        interval=args.interval,
        max_cycles=args.cycles
    )