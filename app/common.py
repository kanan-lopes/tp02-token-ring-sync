import json
import os
import random
import time
from datetime import datetime, timezone
from typing import Any, Dict, Optional


CLUSTER_SIZE = int(os.getenv("CLUSTER_SIZE", "5"))

PEER_ID = os.getenv("PEER_ID", "peer0")
PEER_INDEX = int(os.getenv("PEER_INDEX", "0"))
NEXT_PEER_URL = os.getenv("NEXT_PEER_URL", "http://peer1:8000")

INITIAL_TOKEN_HOLDER = os.getenv("INITIAL_TOKEN_HOLDER", "false").lower() == "true"

RESOURCE_LOG_PATH = os.getenv("RESOURCE_LOG_PATH", "/logs/resource.log")
CLIENT_LOG_PATH = os.getenv("CLIENT_LOG_PATH", "/logs/clients.log")

TP_MODE = os.getenv("TP_MODE", "tp2")

STORE_URLS = [
    url.strip()
    for url in os.getenv("STORE_URLS", "").split(",")
    if url.strip()
]

STORE_WRITE_QUORUM = int(os.getenv("STORE_WRITE_QUORUM", "2"))
STORE_TIMEOUT_SECONDS = float(os.getenv("STORE_TIMEOUT_SECONDS", "2.0"))
STORE_LOG_PATH = os.getenv("STORE_LOG_PATH", "/logs/store.log")


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def current_millis() -> int:
    return int(time.time() * 1000)


def sleep_random_seconds(min_seconds: float, max_seconds: float) -> None:
    time.sleep(random.uniform(min_seconds, max_seconds))


def make_request_id(client_id: str, sequence: int) -> str:
    return f"{client_id}-{sequence}-{current_millis()}"


def make_empty_token() -> Dict[str, Any]:
    return {
        "round": 0,
        "slots": [None for _ in range(CLUSTER_SIZE)]
    }


def build_request(
    client_id: str,
    request_id: str,
    client_timestamp: int,
    cluster_received_timestamp: int,
    peer_id: str,
    peer_index: int,
) -> Dict[str, Any]:
    return {
        "client_id": client_id,
        "request_id": request_id,
        "client_timestamp": client_timestamp,
        "cluster_received_timestamp": cluster_received_timestamp,
        "peer_id": peer_id,
        "peer_index": peer_index,
        "created_at": now_iso(),
    }


def request_sort_key(request: Dict[str, Any]) -> tuple:
    """
    Define a prioridade de acesso ao recurso R.

    Primeiro critério: timestamp gerado pelo peer do Cluster Sync.
    Segundo critério: timestamp enviado pelo cliente.
    Depois usamos IDs para desempate determinístico.
    """
    return (
        request.get("cluster_received_timestamp", request["client_timestamp"]),
        request["client_timestamp"],
        request["peer_id"],
        request["client_id"],
        request["request_id"],
    )


def get_smallest_request(token: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    requests = [slot for slot in token["slots"] if slot is not None]

    if not requests:
        return None

    return sorted(requests, key=request_sort_key)[0]


def append_json_log(path: str, event: str, data: Dict[str, Any]) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)

    record = {
        "time": now_iso(),
        "event": event,
        **data,
    }

    with open(path, "a", encoding="utf-8") as file:
        file.write(json.dumps(record, ensure_ascii=False) + "\n")