import asyncio
import json
import os
import random
from typing import Any, Dict

from fastapi import FastAPI, HTTPException

from app.common import append_json_log, now_iso


STORE_ID = os.getenv("STORE_ID", "store0")
STORE_INDEX = int(os.getenv("STORE_INDEX", "0"))

STORE_DATA_PATH = os.getenv("STORE_DATA_PATH", f"/store_data/{STORE_ID}.json")
STORE_LOG_PATH = os.getenv("STORE_LOG_PATH", "/logs/store.log")

app = FastAPI(title=f"Cluster Store - {STORE_ID}")

store_lock = asyncio.Lock()


def ensure_store_file() -> None:
    os.makedirs(os.path.dirname(STORE_DATA_PATH), exist_ok=True)

    if not os.path.exists(STORE_DATA_PATH):
        with open(STORE_DATA_PATH, "w", encoding="utf-8") as file:
            json.dump({"writes": []}, file, ensure_ascii=False, indent=2)


def read_store_state() -> Dict[str, Any]:
    ensure_store_file()

    with open(STORE_DATA_PATH, "r", encoding="utf-8") as file:
        return json.load(file)


def write_store_state(state: Dict[str, Any]) -> None:
    ensure_store_file()

    with open(STORE_DATA_PATH, "w", encoding="utf-8") as file:
        json.dump(state, file, ensure_ascii=False, indent=2)


@app.get("/health")
async def health() -> Dict[str, Any]:
    return {
        "status": "UP",
        "store_id": STORE_ID,
        "store_index": STORE_INDEX,
    }


@app.get("/state")
async def state() -> Dict[str, Any]:
    async with store_lock:
        return read_store_state()


@app.post("/write")
async def write_resource(payload: Dict[str, Any]) -> Dict[str, Any]:
    request_id = payload.get("request_id")
    client_id = payload.get("client_id")
    peer_id = payload.get("peer_id")
    resource = payload.get("resource", "R")

    if request_id is None:
        raise HTTPException(status_code=400, detail="request_id não informado.")

    append_json_log(
        STORE_LOG_PATH,
        "STORE_WRITE_RECEIVED",
        {
            "store_id": STORE_ID,
            "store_index": STORE_INDEX,
            "request_id": request_id,
            "client_id": client_id,
            "peer_id": peer_id,
            "resource": resource,
        },
    )

    # Agora o acesso ao recurso R ocorre no Cluster Store.
    # Mantemos o tempo de 0.2 a 1 segundo como simulação da escrita real.
    await asyncio.sleep(random.uniform(0.2, 1.0))

    async with store_lock:
        state = read_store_state()

        writes = state.setdefault("writes", [])

        already_written = any(
            item.get("request_id") == request_id
            for item in writes
        )

        if not already_written:
            writes.append(
                {
                    "store_id": STORE_ID,
                    "store_index": STORE_INDEX,
                    "request_id": request_id,
                    "client_id": client_id,
                    "peer_id": peer_id,
                    "resource": resource,
                    "operation": payload.get("operation", "write"),
                    "version": payload.get("version"),
                    "written_at": now_iso(),
                }
            )

            write_store_state(state)

            event_name = "STORE_WRITE_COMMITTED"
        else:
            event_name = "STORE_WRITE_DUPLICATED_ACK"

    append_json_log(
        STORE_LOG_PATH,
        event_name,
        {
            "store_id": STORE_ID,
            "store_index": STORE_INDEX,
            "request_id": request_id,
            "client_id": client_id,
            "peer_id": peer_id,
            "resource": resource,
        },
    )

    return {
        "status": "ACK",
        "store_id": STORE_ID,
        "store_index": STORE_INDEX,
        "request_id": request_id,
    }