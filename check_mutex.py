import json
from pathlib import Path
from typing import Any, Dict, List


RESOURCE_LOG = Path("logs/resource.log")
CLIENT_LOG = Path("logs/clients.log")


def load_json_lines(path: Path) -> List[Dict[str, Any]]:
    if not path.exists():
        print(f"Arquivo não encontrado: {path}")
        return []

    records = []

    with path.open("r", encoding="utf-8") as file:
        for line_number, line in enumerate(file, start=1):
            line = line.strip()

            if not line:
                continue

            try:
                records.append(json.loads(line))
            except json.JSONDecodeError:
                print(f"Linha inválida em {path}:{line_number}")
                print(line)

    return records


def check_mutual_exclusion(resource_events: List[Dict[str, Any]]) -> bool:
    """
    Verifica se existe mais de um processo dentro da seção crítica ao mesmo tempo.

    Regra:
    - ENTER_CS abre uma seção crítica.
    - EXIT_CS fecha a seção crítica.
    - Se aparecer ENTER_CS enquanto já existe uma seção crítica aberta,
      houve violação de exclusão mútua.
    """
    current_holder = None
    violations = []

    for event in resource_events:
        event_type = event.get("event")

        if event_type == "ENTER_CS":
            if current_holder is not None:
                violations.append(
                    {
                        "problem": "ENTER_CS enquanto outro peer ainda estava na seção crítica",
                        "current_holder": current_holder,
                        "new_enter": event,
                    }
                )
            else:
                current_holder = event

        elif event_type == "EXIT_CS":
            if current_holder is None:
                violations.append(
                    {
                        "problem": "EXIT_CS sem ENTER_CS correspondente",
                        "exit_event": event,
                    }
                )
            else:
                if event.get("request_id") != current_holder.get("request_id"):
                    violations.append(
                        {
                            "problem": "EXIT_CS de request diferente do ENTER_CS aberto",
                            "current_holder": current_holder,
                            "exit_event": event,
                        }
                    )

                current_holder = None

    if current_holder is not None:
        violations.append(
            {
                "problem": "Execução terminou com seção crítica ainda aberta",
                "current_holder": current_holder,
            }
        )

    if violations:
        print("\nVIOLAÇÕES DE EXCLUSÃO MÚTUA ENCONTRADAS:\n")

        for index, violation in enumerate(violations, start=1):
            print(f"Violação {index}:")
            print(json.dumps(violation, indent=2, ensure_ascii=False))
            print()

        return False

    print("Nenhuma violação de exclusão mútua encontrada.")
    return True


def print_summary(
    resource_events: List[Dict[str, Any]],
    client_events: List[Dict[str, Any]],
) -> None:
    enter_count = sum(1 for event in resource_events if event.get("event") == "ENTER_CS")
    write_count = sum(1 for event in resource_events if event.get("event") == "WRITE_R")
    exit_count = sum(1 for event in resource_events if event.get("event") == "EXIT_CS")
    committed_sent_count = sum(
        1 for event in resource_events if event.get("event") == "COMMITTED_SENT_TO_CLIENT"
    )
    committed_received_count = sum(
        1 for event in client_events if event.get("event") == "COMMITTED_RECEIVED"
    )
    client_finished_count = sum(
        1 for event in client_events if event.get("event") == "CLIENT_FINISHED"
    )

    print("\nResumo da execução:")
    print(f"- ENTER_CS: {enter_count}")
    print(f"- WRITE_R: {write_count}")
    print(f"- EXIT_CS: {exit_count}")
    print(f"- COMMITTED enviados aos clientes: {committed_sent_count}")
    print(f"- COMMITTED recebidos pelos clientes: {committed_received_count}")
    print(f"- Clientes finalizados: {client_finished_count}")

    if enter_count == write_count == exit_count == committed_sent_count:
        print("- Contagem interna consistente.")
    else:
        print("- Atenção: contagem interna inconsistente.")

    if committed_received_count == committed_sent_count:
        print("- Todos os COMMITTED enviados foram recebidos pelos clientes.")
    else:
        print("- Atenção: diferença entre COMMITTED enviados e recebidos.")


def main() -> None:
    resource_events = load_json_lines(RESOURCE_LOG)
    client_events = load_json_lines(CLIENT_LOG)

    print_summary(resource_events, client_events)
    check_mutual_exclusion(resource_events)


if __name__ == "__main__":
    main()