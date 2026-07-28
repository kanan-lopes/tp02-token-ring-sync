import asyncio
import random
from collections import deque
from typing import Any, Dict, Optional

import httpx
from fastapi import FastAPI, HTTPException

from app.common import (
    CLUSTER_SIZE,
    INITIAL_TOKEN_HOLDER,
    NEXT_PEER_URL,
    PEER_ID,
    PEER_INDEX,
    RESOURCE_LOG_PATH,
    TP_MODE,
    STORE_URLS,
    STORE_WRITE_QUORUM,
    STORE_TIMEOUT_SECONDS,
    append_json_log,
    build_request,
    current_millis,
    get_smallest_request,
    make_empty_token,
    now_iso,
)


app = FastAPI(title=f"Cluster Sync Peer {PEER_ID}")

state_lock = asyncio.Lock()

# Pedidos recebidos de clientes, mas ainda não inseridos no token.
pending_requests = deque()

# Eventos usados para manter o cliente aguardando até receber COMMITTED.
waiting_events: Dict[str, asyncio.Event] = {}

# Respostas finais para cada request_id.
waiting_results: Dict[str, Dict[str, Any]] = {}

# Controla se este peer já possui um pedido próprio circulando no token.
request_in_token_id: Optional[str] = None


@app.get("/health")
async def health() -> Dict[str, Any]:
    return {
        "status": "ok",
        "peer_id": PEER_ID,
        "peer_index": PEER_INDEX,
        "next_peer_url": NEXT_PEER_URL,
    }


@app.post("/request")
async def receive_client_request(payload: Dict[str, Any]) -> Dict[str, Any]:
    """
    Endpoint chamado pelo cliente.

    O cliente envia:
    - client_id
    - request_id
    - timestamp

    Este endpoint só responde quando o acesso ao recurso R for concluído.
    """
    client_id = payload.get("client_id")
    request_id = payload.get("request_id")
    client_timestamp = payload.get(
        "client_timestamp", payload.get("timestamp"))

    if not client_id or not request_id or client_timestamp is None:
        raise HTTPException(
            status_code=400,
            detail="Payload inválido. Envie client_id, request_id e timestamp.",
        )

    event = asyncio.Event()

    cluster_received_timestamp = current_millis()

    cluster_request = build_request(
        client_id=str(client_id),
        request_id=str(request_id),
        client_timestamp=int(client_timestamp),
        cluster_received_timestamp=cluster_received_timestamp,
        peer_id=PEER_ID,
        peer_index=PEER_INDEX,
    )

    async with state_lock:
        if request_id in waiting_events:
            raise HTTPException(
                status_code=409,
                detail=f"request_id duplicado: {request_id}",
            )

        pending_requests.append(cluster_request)
        waiting_events[str(request_id)] = event

    append_json_log(
        RESOURCE_LOG_PATH,
        "CLIENT_REQUEST_RECEIVED",
        {
            "peer_id": PEER_ID,
            "peer_index": PEER_INDEX,
            "client_id": client_id,
            "request_id": request_id,
            "client_timestamp": int(client_timestamp),
            "cluster_received_timestamp": cluster_received_timestamp,
        },
    )

    # O cliente fica bloqueado aqui até este peer entrar na seção crítica
    # e concluir o acesso ao recurso R.
    await event.wait()

    async with state_lock:
        result = waiting_results.pop(str(request_id), None)
        waiting_events.pop(str(request_id), None)

    if result is None:
        raise HTTPException(
            status_code=500,
            detail="Pedido finalizado, mas resultado não encontrado.",
        )

    return result


@app.post("/token")
async def receive_token(payload: Dict[str, Any]) -> Dict[str, Any]:
    """
    Endpoint chamado pelo peer anterior no anel.

    Importante:
    A função não processa o token de forma bloqueante na própria requisição.
    Ela agenda uma tarefa assíncrona e responde rapidamente para evitar
    cadeia infinita de chamadas HTTP entre peers.
    """
    token = payload.get("token")
    from_peer = payload.get("from_peer")

    if token is None:
        raise HTTPException(status_code=400, detail="Token não informado.")

    asyncio.create_task(process_token(
        token=token, from_peer=from_peer, local_start=False))

    return {
        "status": "TOKEN_ACCEPTED",
        "peer_id": PEER_ID,
    }


async def process_token(
    token: Dict[str, Any],
    from_peer: Optional[str] = None,
    local_start: bool = False,
) -> None:
    """
    Processa o token quando ele chega neste peer.

    Regras principais:
    1. Cada peer escreve apenas na sua posição do vetor.
    2. Se não houver pedido local, escreve NULL.
    3. Se houver pedido local, insere no token.
    4. Se o pedido já deu uma volta completa e for o menor timestamp,
       entra na seção crítica.
    5. Depois repassa o token para o próximo peer do anel.
    """
    global request_in_token_id

    normalize_token(token)

    # Quando o token volta ao peer0 vindo do final do anel,
    # consideramos que uma volta foi concluída.
    if PEER_INDEX == 0 and not local_start:
        token["round"] = int(token.get("round", 0)) + 1

    append_json_log(
        RESOURCE_LOG_PATH,
        "TOKEN_RECEIVED",
        {
            "peer_id": PEER_ID,
            "peer_index": PEER_INDEX,
            "from_peer": from_peer,
            "token_round": token["round"],
            "token_slots": summarize_slots(token),
        },
    )

    request_to_commit: Optional[Dict[str, Any]] = None
    inserted_request: Optional[Dict[str, Any]] = None

    async with state_lock:
        current_slot = token["slots"][PEER_INDEX]

        # Caso 1: já existe um pedido deste peer na posição do token.
        if current_slot is not None and current_slot.get("peer_id") == PEER_ID:
            request_in_token_id = current_slot["request_id"]

            inserted_round = int(current_slot.get(
                "inserted_token_round", token["round"]))
            completed_full_ring = int(token["round"]) > inserted_round

            if completed_full_ring:
                smallest_request = get_smallest_request(token)

                if (
                    smallest_request is not None
                    and smallest_request["request_id"] == current_slot["request_id"]
                ):
                    request_to_commit = current_slot

                    # Remove o pedido da posição do peer no token.
                    token["slots"][PEER_INDEX] = None
                    request_in_token_id = None
                else:
                    append_json_log(
                        RESOURCE_LOG_PATH,
                        "REQUEST_WAITING_PRIORITY",
                        {
                            "peer_id": PEER_ID,
                            "peer_index": PEER_INDEX,
                            "request_id": current_slot["request_id"],
                            "token_round": token["round"],
                            "smallest_request_id": (
                                smallest_request["request_id"]
                                if smallest_request is not None
                                else None
                            ),
                        },
                    )

        # Caso 2: posição deste peer está vazia.
        elif current_slot is None:
            if request_in_token_id is None and pending_requests:
                new_request = pending_requests.popleft()
                new_request["inserted_token_round"] = int(token["round"])
                new_request["inserted_at"] = now_iso()

                token["slots"][PEER_INDEX] = new_request
                request_in_token_id = new_request["request_id"]
                inserted_request = new_request

            else:
                # Sem pedido local no momento.
                token["slots"][PEER_INDEX] = None

        # Caso 3: slot ocupado por algo inconsistente.
        else:
            append_json_log(
                RESOURCE_LOG_PATH,
                "TOKEN_SLOT_CONFLICT",
                {
                    "peer_id": PEER_ID,
                    "peer_index": PEER_INDEX,
                    "slot_content": current_slot,
                },
            )

    if inserted_request is not None:
        append_json_log(
            RESOURCE_LOG_PATH,
            "REQUEST_WRITTEN_TO_TOKEN",
            {
                "peer_id": PEER_ID,
                "peer_index": PEER_INDEX,
                "client_id": inserted_request["client_id"],
                "request_id": inserted_request["request_id"],
                "client_timestamp": inserted_request["client_timestamp"],
                "inserted_token_round": inserted_request["inserted_token_round"],
            },
        )

    if request_to_commit is not None:
        await enter_critical_section(request_to_commit)

    await pass_token(token)


async def write_to_cluster_store(request: Dict[str, Any]) -> Dict[str, Any]:
    if not STORE_URLS:
        raise RuntimeError("TP_MODE=tp3, mas STORE_URLS não foi configurado.")

    write_payload = {
        "resource": "R",
        "operation": "write",
        "request_id": request["request_id"],
        "client_id": request["client_id"],
        "client_timestamp": request["client_timestamp"],
        "cluster_received_timestamp": request["cluster_received_timestamp"],
        "peer_id": PEER_ID,
        "peer_index": PEER_INDEX,
        "version": request.get("cluster_received_timestamp", current_millis()),
        "created_at": now_iso(),
    }

    store_urls = list(STORE_URLS)
    random.shuffle(store_urls)

    append_json_log(
        RESOURCE_LOG_PATH,
        "STORE_WRITE_ATTEMPT",
        {
            "peer_id": PEER_ID,
            "peer_index": PEER_INDEX,
            "request_id": request["request_id"],
            "client_id": request["client_id"],
            "store_urls": store_urls,
            "required_quorum": STORE_WRITE_QUORUM,
        },
    )

    acks = []
    failures = []

    async with httpx.AsyncClient(timeout=STORE_TIMEOUT_SECONDS) as client:
        tasks = []

        for store_url in store_urls:
            tasks.append(
                client.post(f"{store_url}/write", json=write_payload)
            )

        responses = await asyncio.gather(*tasks, return_exceptions=True)

    for store_url, response in zip(store_urls, responses):
        if isinstance(response, Exception):
            failures.append(
                {
                    "store_url": store_url,
                    "error": str(response),
                }
            )

            append_json_log(
                RESOURCE_LOG_PATH,
                "STORE_WRITE_FAILED",
                {
                    "peer_id": PEER_ID,
                    "peer_index": PEER_INDEX,
                    "request_id": request["request_id"],
                    "client_id": request["client_id"],
                    "store_url": store_url,
                    "error": str(response),
                },
            )

            continue

        try:
            response.raise_for_status()
            data = response.json()

            if data.get("status") == "ACK":
                acks.append(
                    {
                        "store_url": store_url,
                        "store_id": data.get("store_id"),
                    }
                )

                append_json_log(
                    RESOURCE_LOG_PATH,
                    "STORE_ACK",
                    {
                        "peer_id": PEER_ID,
                        "peer_index": PEER_INDEX,
                        "request_id": request["request_id"],
                        "client_id": request["client_id"],
                        "store_url": store_url,
                        "store_id": data.get("store_id"),
                    },
                )
            else:
                failures.append(
                    {
                        "store_url": store_url,
                        "error": f"Resposta sem ACK: {data}",
                    }
                )

        except Exception as exc:
            failures.append(
                {
                    "store_url": store_url,
                    "error": str(exc),
                }
            )

            append_json_log(
                RESOURCE_LOG_PATH,
                "STORE_WRITE_FAILED",
                {
                    "peer_id": PEER_ID,
                    "peer_index": PEER_INDEX,
                    "request_id": request["request_id"],
                    "client_id": request["client_id"],
                    "store_url": store_url,
                    "error": str(exc),
                },
            )

    quorum_reached = len(acks) >= STORE_WRITE_QUORUM

    if quorum_reached:
        append_json_log(
            RESOURCE_LOG_PATH,
            "STORE_QUORUM_COMMIT",
            {
                "peer_id": PEER_ID,
                "peer_index": PEER_INDEX,
                "request_id": request["request_id"],
                "client_id": request["client_id"],
                "acks": len(acks),
                "required_quorum": STORE_WRITE_QUORUM,
                "ack_stores": acks,
                "failures": failures,
            },
        )

        return {
            "status": "COMMITTED",
            "acks": acks,
            "failures": failures,
            "required_quorum": STORE_WRITE_QUORUM,
        }

    append_json_log(
        RESOURCE_LOG_PATH,
        "STORE_QUORUM_FAILED",
        {
            "peer_id": PEER_ID,
            "peer_index": PEER_INDEX,
            "request_id": request["request_id"],
            "client_id": request["client_id"],
            "acks": len(acks),
            "required_quorum": STORE_WRITE_QUORUM,
            "ack_stores": acks,
            "failures": failures,
        },
    )

    return {
        "status": "ABORTED",
        "acks": acks,
        "failures": failures,
        "required_quorum": STORE_WRITE_QUORUM,
    }


async def enter_critical_section(request: Dict[str, Any]) -> None:
    """
    Executa a seção crítica.

    No TP2, o acesso ao recurso R é hipotético e simulado por sleep.
    No TP3, o acesso ao recurso R ocorre no Cluster Store, com replicação por quórum.
    """
    request_id = request["request_id"]

    append_json_log(
        RESOURCE_LOG_PATH,
        "ENTER_CS",
        {
            "peer_id": PEER_ID,
            "peer_index": PEER_INDEX,
            "client_id": request["client_id"],
            "request_id": request_id,
            "client_timestamp": request["client_timestamp"],
            "tp_mode": TP_MODE,
        },
    )

    store_result = None

    if TP_MODE == "tp3":
        store_result = await write_to_cluster_store(request)

        if store_result["status"] == "COMMITTED":
            append_json_log(
                RESOURCE_LOG_PATH,
                "WRITE_R",
                {
                    "peer_id": PEER_ID,
                    "peer_index": PEER_INDEX,
                    "client_id": request["client_id"],
                    "request_id": request_id,
                    "resource": "R",
                    "operation": "write",
                    "tp_mode": TP_MODE,
                    "acks": len(store_result["acks"]),
                    "required_quorum": store_result["required_quorum"],
                },
            )
        else:
            append_json_log(
                RESOURCE_LOG_PATH,
                "WRITE_R_ABORTED",
                {
                    "peer_id": PEER_ID,
                    "peer_index": PEER_INDEX,
                    "client_id": request["client_id"],
                    "request_id": request_id,
                    "resource": "R",
                    "operation": "write",
                    "tp_mode": TP_MODE,
                    "acks": len(store_result["acks"]),
                    "required_quorum": store_result["required_quorum"],
                    "failures": store_result["failures"],
                },
            )

    else:
        # Comportamento original do TP2:
        # recurso R hipotético e sleep local entre 0.2 e 1 segundo.
        await asyncio.sleep(random.uniform(0.2, 1.0))

        append_json_log(
            RESOURCE_LOG_PATH,
            "WRITE_R",
            {
                "peer_id": PEER_ID,
                "peer_index": PEER_INDEX,
                "client_id": request["client_id"],
                "request_id": request_id,
                "resource": "R",
                "operation": "write",
                "tp_mode": TP_MODE,
            },
        )

    append_json_log(
        RESOURCE_LOG_PATH,
        "EXIT_CS",
        {
            "peer_id": PEER_ID,
            "peer_index": PEER_INDEX,
            "client_id": request["client_id"],
            "request_id": request_id,
            "tp_mode": TP_MODE,
        },
    )

    final_status = "COMMITTED"

    if store_result is not None:
        final_status = store_result["status"]

    result = {
        "status": final_status,
        "peer_id": PEER_ID,
        "peer_index": PEER_INDEX,
        "client_id": request["client_id"],
        "request_id": request_id,
        "committed_at": now_iso(),
        "tp_mode": TP_MODE,
        "store_result": store_result,
    }

    async with state_lock:
        waiting_results[request_id] = result
        event = waiting_events.get(request_id)

    if event is not None:
        event.set()

    append_json_log(
        RESOURCE_LOG_PATH,
        "COMMITTED_SENT_TO_CLIENT" if final_status == "COMMITTED" else "ABORTED_SENT_TO_CLIENT",
        {
            "peer_id": PEER_ID,
            "peer_index": PEER_INDEX,
            "client_id": request["client_id"],
            "request_id": request_id,
            "status": final_status,
            "tp_mode": TP_MODE,
        },
    )


async def pass_token(token: Dict[str, Any]) -> None:
    """
    Repassa o token para o próximo peer do anel.

    Se o próximo peer ainda não estiver disponível, tenta novamente.
    """
    payload = {
        "from_peer": PEER_ID,
        "token": token,
    }

    while True:
        try:
            async with httpx.AsyncClient(timeout=5.0) as client:
                response = await client.post(f"{NEXT_PEER_URL}/token", json=payload)

            if response.status_code < 400:
                append_json_log(
                    RESOURCE_LOG_PATH,
                    "TOKEN_PASS",
                    {
                        "from_peer": PEER_ID,
                        "from_peer_index": PEER_INDEX,
                        "to_peer_url": NEXT_PEER_URL,
                        "token_round": token["round"],
                        "token_slots": summarize_slots(token),
                    },
                )
                return

            append_json_log(
                RESOURCE_LOG_PATH,
                "TOKEN_PASS_HTTP_ERROR",
                {
                    "from_peer": PEER_ID,
                    "to_peer_url": NEXT_PEER_URL,
                    "status_code": response.status_code,
                    "body": response.text,
                },
            )

        except Exception as exc:
            append_json_log(
                RESOURCE_LOG_PATH,
                "TOKEN_PASS_RETRY",
                {
                    "from_peer": PEER_ID,
                    "to_peer_url": NEXT_PEER_URL,
                    "error": str(exc),
                },
            )

        await asyncio.sleep(1.0)


def normalize_token(token: Dict[str, Any]) -> None:
    """
    Garante que o token sempre tenha o formato esperado.
    """
    if "round" not in token:
        token["round"] = 0

    if "slots" not in token or not isinstance(token["slots"], list):
        token["slots"] = [None for _ in range(CLUSTER_SIZE)]

    if len(token["slots"]) < CLUSTER_SIZE:
        missing = CLUSTER_SIZE - len(token["slots"])
        token["slots"].extend([None for _ in range(missing)])

    if len(token["slots"]) > CLUSTER_SIZE:
        token["slots"] = token["slots"][:CLUSTER_SIZE]


def summarize_slots(token: Dict[str, Any]) -> list:
    """
    Cria uma versão curta do vetor do token para log.
    """
    summary = []

    for slot in token["slots"]:
        if slot is None:
            summary.append(None)
        else:
            summary.append(
                {
                    "peer_id": slot.get("peer_id"),
                    "client_id": slot.get("client_id"),
                    "request_id": slot.get("request_id"),
                    "client_timestamp": slot.get("client_timestamp"),
                    "cluster_received_timestamp": slot.get("cluster_received_timestamp"),
                    "inserted_token_round": slot.get("inserted_token_round"),
                }
            )

    return summary


async def start_initial_token() -> None:
    """
    Apenas o peer inicial cria o primeiro token.

    A espera inicial dá tempo para os outros containers subirem.
    """
    await asyncio.sleep(4.0)

    token = make_empty_token()

    append_json_log(
        RESOURCE_LOG_PATH,
        "INITIAL_TOKEN_CREATED",
        {
            "peer_id": PEER_ID,
            "peer_index": PEER_INDEX,
            "token_round": token["round"],
        },
    )

    await process_token(token=token, from_peer=None, local_start=True)


@app.on_event("startup")
async def startup() -> None:
    append_json_log(
        RESOURCE_LOG_PATH,
        "PEER_STARTED",
        {
            "peer_id": PEER_ID,
            "peer_index": PEER_INDEX,
            "next_peer_url": NEXT_PEER_URL,
            "initial_token_holder": INITIAL_TOKEN_HOLDER,
        },
    )

    if INITIAL_TOKEN_HOLDER:
        asyncio.create_task(start_initial_token())
