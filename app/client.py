import asyncio
import os
import random
from typing import Any, Dict

import httpx

from app.common import (
    CLIENT_LOG_PATH,
    append_json_log,
    current_millis,
    make_request_id,
)


CLIENT_ID = os.getenv("CLIENT_ID", "client0")
PEER_URL = os.getenv("PEER_URL", "http://peer0:8000")

MIN_REQUESTS = int(os.getenv("MIN_REQUESTS", "10"))
MAX_REQUESTS = int(os.getenv("MAX_REQUESTS", "20"))


async def wait_peer_ready() -> None:
    """
    Aguarda o peer associado ao cliente ficar disponível.
    """
    while True:
        try:
            async with httpx.AsyncClient(timeout=3.0) as client:
                response = await client.get(f"{PEER_URL}/health")

            if response.status_code == 200:
                append_json_log(
                    CLIENT_LOG_PATH,
                    "CLIENT_PEER_READY",
                    {
                        "client_id": CLIENT_ID,
                        "peer_url": PEER_URL,
                    },
                )
                return

        except Exception as exc:
            append_json_log(
                CLIENT_LOG_PATH,
                "CLIENT_WAITING_PEER",
                {
                    "client_id": CLIENT_ID,
                    "peer_url": PEER_URL,
                    "error": str(exc),
                },
            )

        await asyncio.sleep(1.0)


async def send_request(sequence: int) -> Dict[str, Any]:
    """
    Envia um pedido de escrita ao recurso R para o peer conhecido pelo cliente.
    """
    timestamp = current_millis()
    request_id = make_request_id(CLIENT_ID, sequence)

    payload = {
        "client_id": CLIENT_ID,
        "request_id": request_id,
        "timestamp": timestamp,
    }

    append_json_log(
        CLIENT_LOG_PATH,
        "CLIENT_REQUEST_SENT",
        {
            "client_id": CLIENT_ID,
            "request_id": request_id,
            "sequence": sequence,
            "timestamp": timestamp,
            "peer_url": PEER_URL,
        },
    )

    async with httpx.AsyncClient(timeout=300.0) as client:
        response = await client.post(f"{PEER_URL}/request", json=payload)

    if response.status_code >= 400:
        append_json_log(
            CLIENT_LOG_PATH,
            "CLIENT_REQUEST_ERROR",
            {
                "client_id": CLIENT_ID,
                "request_id": request_id,
                "status_code": response.status_code,
                "body": response.text,
            },
        )

        response.raise_for_status()

    result = response.json()

    append_json_log(
        CLIENT_LOG_PATH,
        "COMMITTED_RECEIVED",
        {
            "client_id": CLIENT_ID,
            "request_id": request_id,
            "sequence": sequence,
            "response": result,
        },
    )

    return result


async def main() -> None:
    """
    Cada cliente faz entre MIN_REQUESTS e MAX_REQUESTS pedidos.

    Após receber COMMITTED, o cliente dorme de 1 a 5 segundos
    e volta a pedir acesso ao recurso R.
    """
    await wait_peer_ready()

    total_requests = random.randint(MIN_REQUESTS, MAX_REQUESTS)

    append_json_log(
        CLIENT_LOG_PATH,
        "CLIENT_STARTED",
        {
            "client_id": CLIENT_ID,
            "peer_url": PEER_URL,
            "total_requests": total_requests,
        },
    )

    for sequence in range(1, total_requests + 1):
        try:
            await send_request(sequence)

        except Exception as exc:
            append_json_log(
                CLIENT_LOG_PATH,
                "CLIENT_EXCEPTION",
                {
                    "client_id": CLIENT_ID,
                    "sequence": sequence,
                    "error": str(exc),
                },
            )

        sleep_time = random.uniform(1.0, 5.0)

        append_json_log(
            CLIENT_LOG_PATH,
            "CLIENT_SLEEP",
            {
                "client_id": CLIENT_ID,
                "sleep_seconds": round(sleep_time, 3),
            },
        )

        await asyncio.sleep(sleep_time)

    append_json_log(
        CLIENT_LOG_PATH,
        "CLIENT_FINISHED",
        {
            "client_id": CLIENT_ID,
            "total_requests": total_requests,
        },
    )


if __name__ == "__main__":
    asyncio.run(main())