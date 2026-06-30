# TP02 - Protocolo de Sincronização Distribuída com Token em Anel

Trabalho Prático 2 da disciplina de Sistemas Distribuídos.

Este projeto implementa um protocolo de sincronização distribuída para controlar o acesso concorrente de múltiplos clientes a um recurso hipotético `R`.

A solução escolhida foi a **Alternativa 2 do enunciado**, baseada em um **token em anel**. O Cluster Sync é formado por processos organizados em anel, onde cada processo conhece apenas o próximo elemento do cluster. Um token contendo um vetor de tamanho igual ao número de processos circula continuamente pelo anel. Cada processo escreve apenas na sua própria posição do vetor.

---

## Objetivo

Garantir que múltiplos clientes possam solicitar acesso de escrita ao recurso `R`, mas que apenas um processo do Cluster Sync entre na seção crítica por vez.

O cliente envia um pedido para um único elemento do Cluster Sync. Após o acesso ao recurso ser concluído, o cliente recebe a mensagem `COMMITTED`.

---

## Arquitetura

A execução usa Docker Compose com:

* 5 clientes;
* 5 processos no Cluster Sync;
* 1 token circulando em anel;
* logs compartilhados para validação.

Topologia do Cluster Sync:

```text
peer0 -> peer1 -> peer2 -> peer3 -> peer4 -> peer0
```

Mapeamento dos clientes:

```text
client0 -> peer0
client1 -> peer1
client2 -> peer2
client3 -> peer3
client4 -> peer4
```

Cada cliente conhece apenas um elemento do Cluster Sync.

---

## Protocolo implementado

O token possui a seguinte estrutura:

```json
{
  "round": 0,
  "slots": [null, null, null, null, null]
}
```

Cada posição do vetor pertence a um peer:

```text
slots[0] -> peer0
slots[1] -> peer1
slots[2] -> peer2
slots[3] -> peer3
slots[4] -> peer4
```

Quando um peer recebe uma requisição de cliente:

1. gera/registra um timestamp de recebimento no Cluster Sync;
2. aguarda a chegada do token;
3. escreve o pedido apenas em sua própria posição do vetor;
4. aguarda o token completar uma volta;
5. verifica se seu pedido possui o menor timestamp;
6. se for o menor, entra na seção crítica;
7. simula escrita no recurso `R`;
8. remove seu pedido do token;
9. responde `COMMITTED` ao cliente;
10. repassa o token ao próximo peer.

Se o peer não possui solicitação pendente, ele mantém sua posição como `NULL`.

---

## Critério de ordenação

Os pedidos são ordenados por:

```text
(cluster_received_timestamp, client_timestamp, peer_id, client_id, request_id)
```

O campo `cluster_received_timestamp` é o timestamp registrado pelo peer quando recebe a solicitação do cliente.

O campo `client_timestamp` é o timestamp enviado pelo cliente.

Os demais campos servem como critério de desempate determinístico.

---

## Estrutura do projeto

```text
tp02-token-ring-sync/
├── app/
│   ├── __init__.py
│   ├── client.py
│   ├── common.py
│   └── peer.py
├── logs/
│   └── .gitkeep
├── check_mutex.py
├── docker-compose.yml
├── Dockerfile
├── README.md
├── requirements.txt
└── .gitignore
```

---

## Requisitos

* Docker
* Docker Compose
* Python 3, apenas para rodar o verificador local `check_mutex.py`

Versões usadas no desenvolvimento:

```text
Ubuntu 23.04
Docker 29.3.1
```

---

## Como executar

Limpe logs antigos:

```bash
rm -f logs/resource.log logs/clients.log
```

Suba o projeto:

```bash
docker compose up --build
```

O sistema irá iniciar:

* 5 peers do Cluster Sync;
* 5 clientes.

Os clientes fazem entre 10 e 50 pedidos de escrita ao recurso `R`.

Após receber `COMMITTED`, cada cliente dorme de 1 a 5 segundos e volta a pedir acesso até concluir sua carga de requisições.

---

## Como acompanhar a execução

Em outro terminal:

```bash
docker compose ps -a
```

Ao final, espera-se que os clientes estejam com status `Exited (0)` e os peers continuem em execução.

Exemplo:

```text
tp02-client0   Exited (0)
tp02-client1   Exited (0)
tp02-client2   Exited (0)
tp02-client3   Exited (0)
tp02-client4   Exited (0)

tp02-peer0     Up
tp02-peer1     Up
tp02-peer2     Up
tp02-peer3     Up
tp02-peer4     Up
```

Os peers continuam ativos porque representam o Cluster Sync e o token continua circulando.

---

## Como parar

No terminal do Docker Compose:

```text
CTRL + C
```

Depois:

```bash
docker compose down
```

---

## Como validar a exclusão mútua

Após parar a execução, rode:

```bash
python3 check_mutex.py
```

Saída esperada:

```text
Resumo da execução:
- ENTER_CS: X
- WRITE_R: X
- EXIT_CS: X
- COMMITTED enviados aos clientes: X
- COMMITTED recebidos pelos clientes: X
- Clientes finalizados: 5
- Contagem interna consistente.
- Todos os COMMITTED enviados foram recebidos pelos clientes.
Nenhuma violação de exclusão mútua encontrada.
```

A verificação garante que não houve dois processos dentro da seção crítica ao mesmo tempo.

---

## Logs

Os logs são gravados em:

```text
logs/resource.log
logs/clients.log
```

Eventos principais:

```text
PEER_STARTED
INITIAL_TOKEN_CREATED
TOKEN_RECEIVED
TOKEN_PASS
CLIENT_REQUEST_RECEIVED
REQUEST_WRITTEN_TO_TOKEN
ENTER_CS
WRITE_R
EXIT_CS
COMMITTED_SENT_TO_CLIENT
COMMITTED_RECEIVED
CLIENT_FINISHED
```

Para verificar se o timestamp do Cluster Sync foi registrado:

```bash
grep -m 3 "cluster_received_timestamp" logs/resource.log
```

---

## Evidência de execução

Em um teste executado com 5 clientes e 5 peers, o verificador retornou:

```text
ENTER_CS: 120
WRITE_R: 120
EXIT_CS: 120
COMMITTED enviados aos clientes: 120
COMMITTED recebidos pelos clientes: 120
Clientes finalizados: 5
Contagem interna consistente.
Todos os COMMITTED enviados foram recebidos pelos clientes.
Nenhuma violação de exclusão mútua encontrada.
```

Isso indica que todos os acessos ao recurso `R` foram serializados corretamente.

---

## Observações

A implementação assume ausência de falhas permanentes nos peers durante a execução. Caso um peer do anel falhe, o token pode deixar de circular. Esse tratamento de falhas não faz parte da versão atual.

A solução não utiliza um nó coordenador central. A sincronização ocorre pela circulação do token entre os processos do Cluster Sync.
