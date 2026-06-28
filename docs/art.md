# Construindo um Broker de Mensagens Distribuído sem Colocar o Orquestrador no Caminho Crítico

> **Como a separação entre Plano de Dados e Plano de Controle permitiu escalar um broker distribuído para aproximadamente 156 mil requisições por segundo mantendo consistência no registro de workers.**

Quando começamos a construir um sistema distribuído de mensageria, uma pergunta aparece quase inevitavelmente:

> **Quem deve coordenar o cluster?**

A solução mais intuitiva é criar um orquestrador central.

Ele conhece todos os brokers, todos os workers, todos os tópicos e pode decidir para onde cada requisição deve ser enviada.

Inicialmente parece uma ótima ideia.

O problema é que, conforme o sistema cresce, esse mesmo componente passa a concentrar praticamente tudo.

Cada mensagem depende dele.

Cada salto de rede adiciona latência.

Cada aumento de carga amplia a pressão sobre um único ponto da arquitetura.

Em vez de tentar tornar o orquestrador cada vez mais rápido, resolvi inverter a pergunta.

> **E se ele nunca participasse do processamento das mensagens?**

Essa simples mudança de perspectiva definiu toda a arquitetura apresentada neste artigo.

---

# Resumo

A arquitetura foi dividida em duas partes independentes.

O **Plano de Dados (Data Plane)** é responsável exclusivamente pelo tráfego das mensagens entre clientes, brokers e workers.

O **Plano de Controle (Control Plane)** mantém os metadados do cluster, como registro de brokers, workers, tópicos e sincronização de estado.

Com essa separação, foi possível atingir aproximadamente **156 mil requisições por segundo**, mantendo o registro dos workers consistente através de ACKs, persistência local e mecanismo de replay.

---

# O problema

Escalar um broker distribuído envolve muito mais do que aumentar o throughput.

Assim que múltiplos brokers entram em cena, surgem novos desafios.

Como descobrir workers registrados em outros brokers?

Como um novo broker entra no cluster?

O que acontece quando o coordenador fica temporariamente indisponível?

Como impedir que registros de workers sejam perdidos durante falhas de comunicação?

Como manter uma visão consistente do estado do cluster?

Uma abordagem bastante comum é centralizar todas essas decisões em um único coordenador.

Embora simples, essa solução cria um gargalo natural.

O mesmo componente passa a ser responsável tanto pelos metadados quanto pelo processamento das mensagens.

Quanto maior o volume de requisições, maior a pressão sobre ele.

---

# A ideia

Em vez de centralizar tudo, a arquitetura separa responsabilidades.

O orquestrador administra apenas os metadados.

Os brokers continuam responsáveis por encaminhar as mensagens diretamente entre si.

Essa separação é conhecida como:

* **Plano de Controle (Control Plane)**
* **Plano de Dados (Data Plane)**

É um conceito bastante utilizado em sistemas modernos, como Kubernetes, Service Meshes e redes definidas por software.

Enquanto o plano de controle responde à pergunta:

> **"Quem existe no cluster?"**

o plano de dados responde:

> **"Como a mensagem chega ao destino?"**

São responsabilidades diferentes e, portanto, podem evoluir de forma independente.

---

# Arquitetura

```mermaid
flowchart LR

Cliente --> Broker1
Cliente --> Broker2
Cliente --> Broker3

WorkerA --> Broker1
WorkerB --> Broker2
WorkerC --> Broker3

Broker1 <-->|Registro / Heartbeat| Orquestrador
Broker2 <-->|Registro / Heartbeat| Orquestrador
Broker3 <-->|Registro / Heartbeat| Orquestrador

Broker1 <-->|REQ/REP| Broker2
Broker2 <-->|REQ/REP| Broker3
Broker1 <-->|REQ/REP| Broker3
```

O detalhe mais importante do diagrama não é a quantidade de brokers.

É perceber que **o orquestrador nunca participa do fluxo das mensagens**.

Sua única responsabilidade é manter o estado global do cluster.

---

# Separando responsabilidades

A arquitetura passa a ter dois caminhos completamente independentes.

## Plano de Dados

Responsável por:

* receber requisições;
* localizar workers;
* encaminhar mensagens entre brokers;
* retornar respostas ao cliente.

Todo o payload da aplicação permanece nesse fluxo.

---

## Plano de Controle

Responsável por:

* descoberta de brokers;
* registro de workers;
* heartbeats;
* sincronização do estado global;
* replicação dos metadados.

Mesmo que o plano de controle fique temporariamente indisponível, os brokers continuam processando requisições utilizando as informações previamente sincronizadas.

---

# Garantindo consistência no registro dos workers

O maior desafio não era encaminhar mensagens.

Era garantir que o estado do cluster permanecesse consistente mesmo durante falhas temporárias.

Para isso, cada atualização de registro segue o mesmo ciclo.

```mermaid
sequenceDiagram

Worker->>Broker: SUB(topic)

Broker->>Log Local: grava atualização

Broker->>Orquestrador: registry_add(update_id)

Orquestrador-->>Broker: ACK(update_id)

Broker->>Log Local: remove atualização
```

Toda alteração é persistida primeiro em um log local.

Somente após o recebimento do ACK do orquestrador ela é removida.

Caso a comunicação seja interrompida, a atualização permanece armazenada e será reenviada automaticamente quando a conexão for restabelecida.

Na prática, falhas temporárias deixam de representar perda de informação e passam a representar apenas atraso na sincronização.

---

# Fluxo das requisições

O caminho percorrido pelas mensagens é completamente diferente.

```mermaid
sequenceDiagram

Cliente->>Broker A: REQ

alt Worker local

Broker A->>Worker

Worker-->>Broker A

else Worker remoto

Broker A->>Broker B

Broker B->>Worker

Worker-->>Broker B

Broker B-->>Broker A

end

Broker A-->>Cliente
```

Observe que o orquestrador não participa desse fluxo.

Ele apenas fornece informações para que os brokers saibam onde encontrar os workers.

Depois disso, toda comunicação ocorre diretamente entre os brokers.

---

# Por que não utilizar Raft?

Essa é uma pergunta bastante comum.

Se já existem algoritmos de consenso como Raft, por que criar outro mecanismo?

A resposta está no papel desempenhado pelo orquestrador.

Neste projeto ele armazena apenas metadados.

Ele não participa do processamento das mensagens.

Uma inconsistência temporária pode atrasar a descoberta de um worker recém-registrado, mas não impede que o restante do sistema continue funcionando.

Isso permite utilizar um mecanismo muito mais simples de sincronização, reduzindo a complexidade sem comprometer o processamento das requisições.

---

# Ambiente de testes

Para validar a arquitetura foram utilizados:

* múltiplos brokers;
* workers distribuídos por tópicos;
* clientes concorrentes gerando carga;
* testes automatizados de integração.

Os experimentos avaliaram principalmente:

* throughput agregado;
* consistência do estado global;
* recuperação após falhas temporárias.

---

# Resultados

O resultado mais interessante não foi apenas o throughput alcançado.

Foi observar que o aumento do número de brokers praticamente não aumentou a carga sobre o orquestrador.

Enquanto o tráfego de mensagens crescia horizontalmente, o tráfego do plano de controle permanecia relativamente estável.

| Métrica                             |                          Resultado |
| ----------------------------------- | ---------------------------------: |
| Brokers                             |                                  3 |
| Workers                             |                       Distribuídos |
| Arquitetura                         | Plano de Dados + Plano de Controle |
| Throughput                          |                 **≈156.000 req/s** |
| Orquestrador no caminho da mensagem |                            **Não** |

Os testes de integração também confirmaram:

* registro correto dos brokers;
* replicação dos workers entre os nós;
* convergência do estado global;
* recuperação automática através do mecanismo de replay.

---

# Lições aprendidas

Algumas decisões arquiteturais tiveram muito mais impacto do que otimizações de baixo nível.

Separar metadados do tráfego das mensagens reduziu significativamente o acoplamento entre coordenação e processamento.

Persistir cada atualização antes da replicação eliminou perdas durante falhas transitórias.

Confirmar cada alteração através de ACK simplificou bastante a lógica de recuperação.

E, principalmente, implementar replay das atualizações mostrou-se muito mais simples do que tentar garantir entrega perfeita em todos os cenários.

---

# Trade-offs

Nenhuma arquitetura é gratuita.

Esse modelo introduz sincronizações periódicas entre brokers e orquestrador.

Clusters maiores exigem ajustes cuidadosos nos intervalos de heartbeat.

A persistência local precisa de mecanismos de compactação e rotação de logs.

Além disso, ambientes de produção provavelmente exigirão múltiplos orquestradores em alta disponibilidade.

---

# Próximos passos

Existem diversas evoluções possíveis para essa arquitetura.

Entre elas:

* sincronização incremental por deltas;
* disseminação de metadados utilizando Gossip Protocol;
* hash consistente para distribuição de tópicos;
* heartbeats adaptativos;
* alta disponibilidade do orquestrador;
* persistência distribuída dos metadados.

---

# Conclusão

O maior aprendizado deste projeto não foi atingir aproximadamente **156 mil requisições por segundo**.

Foi perceber que desempenho costuma ser consequência de boas decisões arquiteturais.

Quando o orquestrador deixou de participar do processamento das mensagens, os brokers puderam escalar de forma independente, enquanto o estado do cluster permaneceu sincronizado através de um plano de controle dedicado.

Em muitos sistemas distribuídos, o componente mais eficiente não é o mais rápido.

É simplesmente aquele que consegue ficar fora do caminho crítico.

---

## Referências

* Martin Kleppmann — *Designing Data-Intensive Applications*
* Andrew S. Tanenbaum — *Distributed Systems*
* Documentação oficial do Python `asyncio`
