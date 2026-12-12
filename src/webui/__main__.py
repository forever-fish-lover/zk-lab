"""uv run python -m src.webui [--port 5000] [--inventory configs/docker.json]"""
import argparse
import logging

from .app import create_app


def main() -> None:
    ap = argparse.ArgumentParser(prog="python -m src.webui")
    ap.add_argument("--inventory", default="configs/docker.json")
    ap.add_argument("--out", default="runs")
    ap.add_argument("--port", type=int, default=5000)
    a = ap.parse_args()
    logging.getLogger("kazoo").setLevel(logging.CRITICAL)
    logging.getLogger("werkzeug").setLevel(logging.WARNING)   # no access-log line for every 1 s poll
    app = create_app(a.inventory, a.out)
    print(f"ZooKeeper 實驗控制台：http://127.0.0.1:{a.port}")
    # 127.0.0.1 only: this panel can kill containers, never expose it on the network
    app.run(host="127.0.0.1", port=a.port, debug=False, threaded=True)


if __name__ == "__main__":
    main()
