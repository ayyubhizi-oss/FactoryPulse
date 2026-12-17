"""Register a local connector without writing its password to disk."""

import json
import os
from pathlib import Path
from urllib.request import Request, urlopen

config = json.loads(
    (Path(__file__).parents[1] / "docker/debezium/connector.template.json").read_text()
)
config["config"]["database.password"] = os.environ["SA_PASSWORD"]
url = (
    os.environ.get("CONNECT_URL", "http://localhost:8083")
    + "/connectors/"
    + config["name"]
    + "/config"
)
request = Request(
    url,
    data=json.dumps(config["config"]).encode(),
    headers={"Content-Type": "application/json"},
    method="PUT",
)
with urlopen(request, timeout=180) as response:
    print(response.status)
