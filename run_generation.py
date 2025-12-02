import argparse

from src import generate_readings

def main():
    parser = argparse.ArgumentParser(description="Generate sensor readings for a given year.")
    parser.add_argument("--year", type=int, default=2020, help="Year for which to generate readings")
    parser.add_argument("--sensors", type=int, default=2021, help="Number of sensors (default 2021)")
    parser.add_argument("--products", type=int, default=11, help="Number of products (default 11)")
    parser.add_argument("--readings_per_hour", type=int, default=15, help="Readings per hour per sensor")
    parser.add_argument("--output_dir", type=str, default="data", help="Directory to save generated readings")

    args = parser.parse_args()

    num_readings = generate_readings(
        year=args.year,
        readings_per_hour_per_sensor=args.readings_per_hour,
        number_of_sensors=args.sensors,
        number_of_products=args.products,
        output_dir=args.output_dir
    )

    print(f"Generated {num_readings} readings for the year {args.year}.")

if __name__ == "__main__":
    main()
