import json
import os
from typing import Dict, List, Set


STORE_DATA_DIR = "store_data"
RESOURCE_LOG_PATH = os.path.join("logs", "resource.log")


def read_json_lines(path: str) -> List[Dict]:
    if not os.path.exists(path):
        return []

    records = []

    with open(path, "r", encoding="utf-8") as file:
        for line in file:
            line = line.strip()

            if not line:
                continue

            try:
                records.append(json.loads(line))
            except json.JSONDecodeError:
                pass

    return records


def read_store_requests(path: str) -> Set[str]:
    if not os.path.exists(path):
        return set()

    with open(path, "r", encoding="utf-8") as file:
        data = json.load(file)

    return {
        item["request_id"]
        for item in data.get("writes", [])
        if "request_id" in item
    }


def main() -> None:
    resource_logs = read_json_lines(RESOURCE_LOG_PATH)

    committed_requests = {
        record["request_id"]
        for record in resource_logs
        if record.get("event") == "STORE_QUORUM_COMMIT"
    }

    store_files = [
        os.path.join(STORE_DATA_DIR, "store0.json"),
        os.path.join(STORE_DATA_DIR, "store1.json"),
        os.path.join(STORE_DATA_DIR, "store2.json"),
    ]

    store_request_sets = {
        os.path.basename(path): read_store_requests(path)
        for path in store_files
    }

    violations = []

    for request_id in sorted(committed_requests):
        replicas = [
            store_name
            for store_name, requests in store_request_sets.items()
            if request_id in requests
        ]

        if len(replicas) < 2:
            violations.append(
                {
                    "request_id": request_id,
                    "replicas": replicas,
                    "replica_count": len(replicas),
                }
            )

    print("Resumo do Cluster Store:")
    print(f"- Escritas com quórum no resource.log: {len(committed_requests)}")

    for store_name, requests in store_request_sets.items():
        print(f"- {store_name}: {len(requests)} escritas registradas")

    if violations:
        print("\nViolações encontradas:")
        for violation in violations:
            print(
                f"- request_id={violation['request_id']} "
                f"replicas={violation['replicas']} "
                f"replica_count={violation['replica_count']}"
            )
    else:
        print("\nNenhuma violação de quórum encontrada.")
        print("Toda escrita confirmada aparece em pelo menos 2 elementos do Cluster Store.")


if __name__ == "__main__":
    main()
