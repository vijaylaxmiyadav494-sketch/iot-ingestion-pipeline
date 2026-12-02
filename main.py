"""Entry point.  `python main.py` runs the self-contained demo; `--source kafka` consumes a real topic."""
import argparse
import logging
import signal

from iot_pipeline.config import Config
from iot_pipeline.monitoring import Monitor
from iot_pipeline.pipeline import Pipeline
from iot_pipeline.schema import default_registry
from iot_pipeline.simulator import generate_events
from iot_pipeline.sinks import SQLiteWarehouse
from iot_pipeline.sources import InMemorySource, KafkaSource
from iot_pipeline.transform import Transformer


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", choices=("sim", "kafka"), default="sim")
    parser.add_argument("--db", default="warehouse.db")
    parser.add_argument("--events", type=int, default=120, help="simulated event count")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-8s %(name)s: %(message)s")
    cfg = Config(db_path=args.db)
    warehouse = SQLiteWarehouse(cfg.db_path)
    monitor = Monitor(cfg, on_alert=warehouse.write_alert)
    source = KafkaSource(cfg) if args.source == "kafka" else InMemorySource(generate_events(args.events))
    pipeline = Pipeline(cfg, source, Transformer(default_registry(), cfg), warehouse, monitor)

    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: pipeline.stop())
    pipeline.run()

    print("\n=== Summary ===")
    print("metrics:", dict(monitor.counters))
    print("rows per schema version:", warehouse.query(
        "SELECT schema_version, COUNT(*) FROM sensor_readings GROUP BY 1 ORDER BY 1"))
    print("dead letters by kind:", warehouse.query(
        "SELECT error_kind, COUNT(*) FROM dead_letter GROUP BY 1"))
    print("alerts:")
    for alert in monitor.alerts:
        print(f"  [{alert.severity}] {alert.kind}: {alert.message}")


if __name__ == "__main__":
    main()
