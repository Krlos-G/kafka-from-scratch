# kafka-from-scratch

🇺🇸 [Read in English](README.md)

Um sistema de mensageria inspirado no [Apache Kafka](https://kafka.apache.org/), escrito do zero em Java para entender por dentro como o Kafka funciona: protocolo binário, coordenação de cluster, armazenamento em log e replicação.

> 🚧 **Em construção:** Stages 1–5 de 8 concluídos.

O projeto segue a série [Building Your Own Kafka-like System From Scratch](https://buildthingsuseful.medium.com/building-your-own-kafka-like-system-from-scratch-a-step-by-step-guide-d3c5f0a303c0), de Raghav. Grande parte dos artigos descreve só a ideia de cada componente, sem o código completo, então vários formatos e detalhes de implementação foram desenhados por mim (veja [Decisões de implementação](#decisões-de-implementação)).

## Progresso

| Stage | Componente | Status |
|---|---|---|
| 1 | Estrutura do projeto (Maven) | ✅ |
| 2 | Protocolo binário (`Protocol`, `BrokerInfo`) | ✅ |
| 3 | Integração com ZooKeeper (`ZookeeperClient`) | ✅ |
| 4 | Camada de storage (`Partition`) | ✅ |
| 5 | Broker (`SimpleKafkaBroker`) | ✅ |
| 6 | Biblioteca cliente | ⏳ |
| 7 | APIs de producer e consumer | ⏳ |
| 8 | Testes | ⏳ |

## O que já está implementado

### Protocolo binário: `Protocol`

Clientes e brokers conversam por um protocolo binário próprio, usando `ByteBuffer`. Toda mensagem começa com **1 byte de tipo**, seguido dos campos num layout fixo. Strings e arrays vão sempre com o tamanho antes (*length-prefixed*).

| Tipo | Código | Layout |
|---|---|---|
| `PRODUCE` | `0x01` | `[tipo][tópico][4 partição][4 tam. msg][msg]` |
| `FETCH` | `0x02` | `[tipo][tópico][4 partição][8 offset][4 maxBytes]` |
| `METADATA` | `0x03` | `[tipo]` |
| `CREATE_TOPIC` | `0x04` | `[tipo][tópico][4 nº partições][2 fator de replicação]` |
| `REPLICATE` | `0x05` | `[tipo][tópico][4 partição][8 offset][4 tam. msg][msg]` |
| `TOPIC_NOTIFICATION` | `0x06` | `[tipo][tópico]` |
| `PRODUCE_RESPONSE` | `0x11` | `[tipo][8 offset]` |
| `FETCH_RESPONSE` | `0x12` | `[tipo][4 qtd.]` + por mensagem: `[8 offset][4 tam.][msg]` |
| `METADATA_RESPONSE` | `0x13` | `[tipo]` + brokers + tópicos → partições → réplicas |
| `ERROR_RESPONSE` | `0x14` | `[tipo][mensagem de erro]` |
| `CREATE_TOPIC_RESPONSE` | `0x15` | `[tipo]` |
| `REPLICATE_RESPONSE` | `0x16` | `[tipo][8 offset]` |

`[tópico]` e outras strings = `[2 bytes tamanho][N bytes UTF-8]`. Números em big-endian.

### Coordenação: `ZookeeperClient`

Um wrapper sobre o cliente oficial do ZooKeeper, que cuida de:

- **Conexão e sessão:** usa um `CountDownLatch` para esperar a conexão e reconecta se a sessão expirar
- **Nós persistentes:** configuração de tópicos e partições (`/topics/...`)
- **Nós efêmeros:** registro dos brokers vivos (`/brokers/ids/<id>`). Se um broker cai, o nó some sozinho
- **Watches:** callbacks para mudanças em nós e nos filhos de um nó, registrados de novo a cada disparo, porque watches do ZooKeeper disparam uma vez só

![Árvore de nós do ZooKeeper usada pelo cluster](docs/zookeeper-tree.png)

### Armazenamento: `Partition`

Cada partição é um **log append-only** dividido em **segmentos** de até 1 MB. Cada segmento tem um par de arquivos com o nome do primeiro offset que ele contém:

```
data/1/pedidos-0/                 ← data/<broker>/<tópico>-<partição>
├── 00000000000000000000.log      ← mensagens: [4 bytes tamanho][mensagem]...
├── 00000000000000000000.index    ← entradas de 16 bytes: [8 offset][8 posição no .log]
├── 00000000000000001523.log
└── 00000000000000001523.index
```

- **`append`:** grava no fim do segmento ativo, faz `force(true)` para garantir durabilidade e registra a posição no índice. Cria um segmento novo quando o atual enche
- **`readMessages(offset, maxBytes)`:** acha o segmento certo, usa o índice para pular direto à posição da mensagem e lê em sequência, atravessando segmentos se precisar
- **Recuperação:** ao iniciar, carrega os segmentos existentes e calcula o próximo offset a partir do último índice. Os dados sobrevivem a reinícios
- **Concorrência:** `ReadWriteLock`, que permite várias leituras simultâneas e uma escrita por vez

### Broker: `SimpleKafkaBroker`

O processo que junta tudo: recebe conexões, guarda as partições em disco e coordena o cluster pelo ZooKeeper.

- **Servidor:** `ServerSocketChannel` não bloqueante aceita as conexões, e um pool de threads atende cada cliente. O primeiro byte do pedido decide qual handler roda
- **Cluster:** cada broker se registra com um nó efêmero e observa `/brokers/ids` para saber quem está vivo
- **Controller:** o primeiro broker a criar o nó efêmero `/controller` vira o controller. Se ele cair, o nó some e os outros disputam a vaga
- **Tópicos:** só o controller cria tópicos. As partições são distribuídas em round-robin (partição *p* → líder `brokers[p % n]`, réplicas nos brokers seguintes) e gravadas no ZooKeeper como `"líder:réplica1,réplica2"`. Os outros brokers são avisados com um `TOPIC_NOTIFICATION`
- **PRODUCE:** só o **líder** da partição aceita escrita. Os outros brokers respondem `Not the leader`, e assim existe uma única ordem de offsets
- **FETCH:** qualquer broker que tenha uma réplica da partição responde
- **Replicação:** depois do `append`, o líder envia um `REPLICATE` a cada seguidor e espera a confirmação antes de responder ao cliente. O seguidor só grava se o offset recebido for exatamente o próximo que ele espera, e assim uma cópia nunca fica fora de ordem
- **Failover:** quando um broker cai, o controller procura as partições que ficaram sem líder, promove a primeira réplica viva e atualiza o ZooKeeper. Os brokers releem o novo líder e a partição volta a aceitar escritas, continuando a sequência de offsets

```
broker 1 (líder da partição 0) cai
  → o nó /brokers/ids/1 some
  → broker 2 vira controller
  → partição 0: "1:1,2" → "2:1,2"
  → o PRODUCE na partição 0 agora vai para o broker 2 e continua do offset seguinte
```

## Decisões de implementação

Pontos em que este projeto difere dos artigos ou completa o que eles não mostram:

- **Layouts do protocolo:** os artigos dão só as assinaturas dos métodos. Os formatos de bytes da tabela acima, principalmente os das respostas, foram definidos aqui.
- **Índice denso em vez de esparso:** o artigo fala em índice esparso, mas descreve a busca calculando a posição direto pelo offset (`offset relativo × 16`), o que só funciona com uma entrada por mensagem. Optei pelo índice denso, que também permite recuperar o próximo offset só pelo tamanho do `.index`.
- **Correções em relação ao artigo do Stage 3:**
  - o `connect()` do artigo criava `/controller` como nó persistente, o que impedia a eleição de controller (que depende de criar esse mesmo nó como efêmero)
  - o `watchNode` do artigo não registrava o watch de novo, então só detectava a primeira mudança
  - os caminhos pai (ex.: `/brokers/ids`) agora são criados recursivamente
- **Broker (Stage 5):**
  - **Replicação síncrona:** o artigo replica em threads separadas, sem esperar. Aqui o líder espera cada seguidor confirmar (como um `acks=all` simplificado), o que evita que duas mensagens cheguem fora de ordem na réplica
  - **`Not the leader` em vez de repassar:** um PRODUCE no broker errado recebe um erro, em vez de ser encaminhado ao líder. Descobrir o líder fica a cargo do cliente (Stage 6), como no Kafka
  - **`TOPIC_NOTIFICATION` reaproveitado:** a mesma mensagem que anuncia um tópico novo também avisa que os líderes mudaram. Ao recebê-la para um tópico já carregado, o broker relê os líderes no ZooKeeper
  - **Formato no ZooKeeper:** texto simples (`"2:1,2"`) em vez do JSON do artigo

## Limitações conhecidas

- **Seguidor atrasado não alcança o líder:** uma réplica que perdeu mensagens (por exemplo, por ter ficado fora do ar) passa a recusar as novas. No Kafka, o seguidor busca do líder o que falta
- **Sem *preferred leader election*:** quem sobe primeiro assume as partições cujo líder ainda está fora do ar, e não devolve a liderança depois
- **Sem framing TCP:** cada pedido é lido numa única leitura de até 1 KB, então mensagens grandes chegam cortadas

## Como rodar

**Requisitos:** Java 21, Maven e Docker (para o ZooKeeper).

```bash
# ZooKeeper
docker run -d --name zookeeper -p 2181:2181 zookeeper:3.8

# gerar o jar
mvn package

# subir dois brokers (argumentos: id, porta, porta do ZooKeeper), cada um num terminal
java -jar target/simple-kafka-1.0-SNAPSHOT.jar 1 9091 2181
java -jar target/simple-kafka-1.0-SNAPSHOT.jar 2 9092 2181
```

O `Main` é um cliente de testes manuais: cria tópicos, produz e consome mensagens e roda um teste interativo de failover (derruba o broker 1 e confere que o broker 2 assume sem perder mensagens).

## Estrutura

```
src/main/java/com/
├── Main.java                    # cliente de testes manuais
└── simplekafka/broker/
    ├── BrokerInfo.java          # dados de um broker (id, host, porta)
    ├── Protocol.java            # encode/decode do protocolo binário
    ├── ZookeeperClient.java     # coordenação via ZooKeeper
    ├── Partition.java           # log segmentado em disco
    └── SimpleKafkaBroker.java   # o broker: rede, cluster, replicação e failover
```
