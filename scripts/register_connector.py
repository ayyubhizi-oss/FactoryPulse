"""Register a local connector without writing its password to disk."""

import json
import os
import re
import secrets
import subprocess
from pathlib import Path
from urllib.request import ProxyHandler, Request, build_opener

config = json.loads(
    (Path(__file__).parents[1] / "docker/debezium/connector.template.json").read_text()
)
endpoint = os.getenv("CONNECT_URL", "http://localhost:8083")
if endpoint not in {"http://localhost:8083", "http://127.0.0.1:8083"}:
    raise SystemExit("Local Connect only")
password = os.environ.get("CDC_PASSWORD")
if not password:
    password = "Fp9!" + secrets.token_hex(24)
    sql = (
        (Path(__file__).parents[1] / "database/cdc/03_reader.sql")
        .read_text()
        .replace("$(GeneratedPassword)", password)
    )
    env = dict(os.environ, SQLCMDPASSWORD=os.environ["SA_PASSWORD"])
    result = subprocess.run(
        ["sqlcmd", "-S", "tcp:127.0.0.1,1433", "-U", "sa", "-C", "-b", "-x"],
        env=env,
        input=sql,
        text=True,
        capture_output=True,
    )
    if result.returncode:
        raise SystemExit(
            "CDC provisioning failed: "
            + str(re.findall(r"Msg [0-9]+", result.stdout + result.stderr))
        )
config["config"]["database.password"] = password

url = endpoint + "/connectors/" + config["name"] + "/config"
request = Request(
    url,
    data=json.dumps(config["config"]).encode(),
    headers={"Content-Type": "application/json"},
    method="PUT",
)
with build_opener(ProxyHandler({})).open(request, timeout=180) as response:
    print(response.status)
