# Escalando Mensageria Distribuída Sem Colocar o Orquestrador no Caminho Crítico

## Como separar plano de dados e plano de controle ajudou a manter alta vazão com consistência de registro de workers

> **Resumo:** Este artigo apresenta um estudo prático com múltiplos brokers, workers por tópico e um orquestrador dedicado ao plano de controle. No cenário testado, a solução atingiu aproximadamente **156.000 req/s**, mantendo consistência de registro e replicação de workers entre brokers.

---

## TL;DR

- O orquestrador ficou fora do caminho quente REQ/REP.
- Brokers e workers sustentam o throughput no plano de dados.
- Registro de workers usa persistência local + ACK por `update_id` + replay.
- Testes de integração validaram registro de brokers e replicação de workers.
- Resultado observado: ~**156k req/s** em carga concorrente.

---

## 1. Contexto

Escalar mensageria distribuída costuma revelar um problema recorrente: **performance sem governança de estado não é suficiente**.

Quando há múltiplos brokers, surgem perguntas operacionais críticas:

- quais brokers estão ativos?
- em qual broker cada worker está registrado?
- como manter estado global consistente sem centralizar tráfego de dados?

A motivação deste estudo foi atacar exatamente esse ponto.

---

## 2. Problema e motivação

Em arquiteturas distribuídas de mensageria, os principais riscos são:

- perda de updates de registro durante indisponibilidade temporária do coordenador;
- inconsistência entre estado local e estado global de workers;
- gargalo de throughput quando o coordenador entra no fluxo de payload.

A hipótese adotada foi: **separar plano de dados e plano de controle** melhora escalabilidade sem sacrificar consistência operacional.

---

## 3. Arquitetura proposta

### 3.1 Visão de componentes

```mermaid
flowchart LR
    C[Cliente] --> B1[Broker 9000]
    C --> B2[Broker 9001]
    C --> B3[Broker 9002]

    W1[Worker A] -->|HELLO/SUB| B1
    W2[Worker B] -->|HELLO/SUB| B2
    W3[Worker C] -->|HELLO/SUB| B3

    B1 <-->|register/heartbeat/registry_state| O[Orquestrador]
    B2 <-->|register/heartbeat/registry_state| O
    B3 <-->|register/heartbeat/registry_state| O

    B1 <-->|encaminhamento REQ/REP| B2
    B2 <-->|encaminhamento REQ/REP| B3
    B1 <-->|encaminhamento REQ/REP| B3
```

### 3.2 Separação de responsabilidades

- **Data plane:** cliente, broker e worker processam requisições e respostas.
- **Control plane:** orquestrador mantém visão global de presença e workers.

### 3.3 Mecanismos de confiabilidade no controle

- persistência local de updates (`add/remove`) no broker;
- ACK correlacionado por `update_id`;
- retry/backoff;
- replay de updates pendentes após reconexão;
- limpeza de workers stale por TTL no orquestrador.

---

## 4. Fluxos principais

### 4.1 Fluxo REQ/REP

```mermaid
sequenceDiagram
    autonumber
    participant C as Cliente
    participant Bsrc as Broker origem
    participant Bdst as Broker destino
    participant W as Worker
    participant O as Orquestrador

    C->>Bsrc: REQ(topic, correlation_id)
    Bsrc->>Bsrc: tenta worker local

    alt existe worker local
        Bsrc->>W: REQ
        W-->>Bsrc: REP
        Bsrc-->>C: REP
    else sem worker local
        Bsrc->>Bsrc: usa metadados remotos sincronizados
        Bsrc->>Bdst: REQ encaminhada
        Bdst->>W: REQ
        W-->>Bdst: REP
        Bdst-->>Bsrc: REP
        Bsrc-->>C: REP
    end

    Note over O: Orquestrador não participa do payload REQ/REP
```

### 4.2 Fluxo de registro e replay

```mermaid
sequenceDiagram
    autonumber
    participant W as Worker
    participant B as Broker
    participant F as Fila persistida JSONL
    participant O as Orquestrador

    W->>B: HELLO + SUB(topic)
    B->>F: append registry_add(update_id)
    B->>O: registry_add(update_id)
    O-->>B: ACK(status=ok, update_id)
    B->>F: remove update confirmado

    loop heartbeat/sync
        B->>O: heartbeat(node_id)
        B->>O: registry_state
        O-->>B: estado global
    end

    W--xB: desconexão
    B->>F: append registry_remove(update_id, topic)
    B->>O: registry_remove(update_id, topic)
    O-->>B: ACK(status=ok, update_id)
    B->>F: remove update confirmado
```

---

## 5. Metodologia do estudo

A avaliação combinou benchmark concorrente e testes de integração:

1. múltiplos brokers ativos;
2. workers em tópicos distribuídos;
3. clientes concorrentes para carga;
4. validação automática de registro/replicação.

Critérios observados:

- throughput agregado (req/s);
- consistência do `registry_state` no orquestrador;
- comportamento sob reconciliação de estado.

---

## 6. Resultados

No cenário executado, foi observada vazão de aproximadamente **156.000 requisições por segundo**.

Além de throughput, os testes de integração confirmaram:

- registro de múltiplos brokers no orquestrador;
- replicação de workers entre brokers;
- convergência do estado global para roteamento remoto.

---

## 7. Benefícios e trade-offs

### Benefícios

- escalabilidade horizontal no plano de dados;
- governança centralizada de metadados;
- menor acoplamento entre coordenação e processamento;
- recuperação de updates de registro após falhas transitórias.

### Trade-offs

- custo de sincronização periódica em clusters grandes;
- necessidade de tuning de heartbeat/sync;
- gestão de persistência local de updates (rotação/compactação);
- necessidade de HA do orquestrador em produção.

---

## 8. Conclusão

A principal conclusão é arquitetural: **manter o orquestrador fora do caminho crítico de dados permite combinar alta vazão e consistência operacional**.

Próximos passos recomendados:

1. sincronização incremental por delta;
2. jitter/coalescing no control plane;
3. testes de falha/restart sob carga contínua;
4. monitoramento sistemático de p95/p99 e taxa de erro.

---

## 9. Referências sugeridas

- Tanenbaum, A.; Van Steen, M. *Distributed Systems*.
- Kleppmann, M. *Designing Data-Intensive Applications*.
- Documentação oficial do Python `asyncio`.

---

## 10. Observação sobre imagens

Se a plataforma de publicação não renderizar Mermaid, exporte os diagramas para PNG/SVG e substitua os blocos por imagens Markdown, por exemplo:

```md
![Arquitetura geral](images/arquitetura-geral.png)
![Fluxo REQ/REP](images/fluxo-req-rep.png)
![Fluxo de registro](images/fluxo-registro.png)
```
