package com;

import com.simplekafka.broker.BrokerInfo;
import com.simplekafka.broker.Protocol;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;

public class Main {

    // abre conexão, envia o pedido, lê a resposta e fecha
    static ByteBuffer send(int port, ByteBuffer request) throws IOException {
        try (SocketChannel ch = SocketChannel.open(new InetSocketAddress("localhost", port))) {
            while (request.hasRemaining()) {
                ch.write(request);
            }
            ByteBuffer response = ByteBuffer.allocate(64 * 1024);
            ch.read(response);
            response.flip();
            return response;
        }
    }

    public static void main(String[] args) throws Exception {
        failover();
        // testesBasicos();
    }

    // Stage 5b: o líder da partição 0 cai e o broker 2 assume
    // pré-requisito: pasta data/ apagada, Broker 1 e Broker 2 rodando, partição 0 com líder 1
    static void failover() throws Exception {
        System.out.println("=== 1. Líderes atuais ===");
        printLeaders(9091);
        Protocol.PartitionMetadata p0 = partition0(9091);
        if (p0 == null || p0.getLeader() != 1) {
            System.out.println("\n⚠ A partição 0 precisa ter o broker 1 como líder para este teste.");
            return;
        }

        System.out.println("\n=== 2. PRODUCE na partição 0 pelo líder (broker 1) ===");
        for (String texto : new String[]{"antes #1", "antes #2", "antes #3"}) {
            produce(9091, texto);
        }

        System.out.println("\n=== 3. Réplica no broker 2 (deve ter as mesmas mensagens) ===");
        printFetch(send(9092, Protocol.encodeFetchRequest("pedidos", 0, 0, 100000)));

        System.out.println("\n>>> Agora PARE o Broker 1 no IntelliJ e aperte ENTER aqui no console...");
        System.in.read();

        System.out.println("=== 4. Esperando o broker 2 assumir a partição 0 ===");
        // o ZooKeeper pode levar até 30 s (SESSION_TIMEOUT) para perceber que o broker 1 morreu
        boolean assumiu = false;
        for (int tentativa = 1; tentativa <= 45; tentativa++) {
            Protocol.ProduceResult r = Protocol.decodeProduceResponse(
                    send(9092, Protocol.encodeProduceRequest("pedidos", 0, "depois #1".getBytes(StandardCharsets.UTF_8))));
            if (r.isSuccess()) {
                System.out.println("  tentativa " + tentativa + ": \"depois #1\" → offset " + r.getOffset() + " ✅");
                assumiu = true;
                break;
            }
            System.out.println("  tentativa " + tentativa + ": " + r.getError());
            Thread.sleep(1000);
        }
        if (!assumiu) {
            System.out.println("\n⚠ O broker 2 não assumiu em 45 s. Confira o log dele.");
            return;
        }

        System.out.println("\n=== 5. Mais PRODUCE pelo novo líder (broker 2) ===");
        produce(9092, "depois #2");
        produce(9092, "depois #3");

        System.out.println("\n=== 6. FETCH no broker 2: antes e depois da queda, na sequência ===");
        printFetch(send(9092, Protocol.encodeFetchRequest("pedidos", 0, 0, 100000)));

        System.out.println("\n=== 7. Líderes depois do failover ===");
        printLeaders(9092);
    }

    static void produce(int port, String texto) throws IOException {
        Protocol.ProduceResult r = Protocol.decodeProduceResponse(
                send(port, Protocol.encodeProduceRequest("pedidos", 0, texto.getBytes(StandardCharsets.UTF_8))));
        System.out.println("  \"" + texto + "\" → offset " + r.getOffset() + " | erro: " + r.getError());
    }

    static Protocol.PartitionMetadata partition0(int port) throws IOException {
        Protocol.MetadataResult result = Protocol.decodeMetadataResponse(send(port, Protocol.encodeMetadataRequest()));
        for (Protocol.TopicMetadata t : result.getTopics()) {
            if (t.getName().equals("pedidos")) {
                for (Protocol.PartitionMetadata p : t.getPartitions()) {
                    if (p.getId() == 0) return p;
                }
            }
        }
        return null;
    }

    static void printLeaders(int port) throws IOException {
        Protocol.MetadataResult result = Protocol.decodeMetadataResponse(send(port, Protocol.encodeMetadataRequest()));
        if (!result.isSuccess()) {
            System.out.println("  erro: " + result.getError());
            return;
        }
        for (Protocol.TopicMetadata t : result.getTopics()) {
            for (Protocol.PartitionMetadata p : t.getPartitions()) {
                System.out.println("  " + t.getName() + " partição " + p.getId() + " → líder " + p.getLeader() + ", réplicas " + p.getReplicas());
            }
        }
    }

    // testes das partes 4 e 5a
    static void testesBasicos() throws IOException {
        System.out.println("=== 1. PRODUCE na partição 0 pelo líder (broker 1) ===");
        for (String texto : new String[]{"pedido #1", "pedido #2", "pedido #3"}) {
            byte[] msg = texto.getBytes(StandardCharsets.UTF_8);
            Protocol.ProduceResult r = Protocol.decodeProduceResponse(
                    send(9091, Protocol.encodeProduceRequest("pedidos", 0, msg)));
            System.out.println("  \"" + texto + "\" → offset " + r.getOffset() + " | erro: " + r.getError());
        }

        System.out.println("\n=== 2. PRODUCE na partição 1 pelo broker errado (o líder é o 2) ===");
        Protocol.ProduceResult r2 = Protocol.decodeProduceResponse(
                send(9091, Protocol.encodeProduceRequest("pedidos", 1, "x".getBytes(StandardCharsets.UTF_8))));
        System.out.println("  erro: " + r2.getError());

        System.out.println("\n=== 3. PRODUCE num tópico que não existe ===");
        Protocol.ProduceResult r3 = Protocol.decodeProduceResponse(
                send(9091, Protocol.encodeProduceRequest("nao existe", 0, "x".getBytes(StandardCharsets.UTF_8))));
        System.out.println("  erro: " + r3.getError());

        System.out.println("\n=== 4. FETCH da partição 0 a partir do offset 0 ===");
        printFetch(send(9091, Protocol.encodeFetchRequest("pedidos", 0, 0, 100000)));

        System.out.println("\n=== 5. FETCH da partição 0 a partir do offset 1 (confere o offset + i) ===");
        printFetch(send(9091, Protocol.encodeFetchRequest("pedidos", 0, 1, 100000)));

        System.out.println("\n=== 6. FETCH da partição 0 no broker 2 (sem replicação ainda) ===");
        printFetch(send(9092, Protocol.encodeFetchRequest("pedidos", 0, 0, 100000)));
    }

    // lê a FETCH_RESPONSE na mão para mostrar também o offset de cada mensagem
    // (o decodeFetchResponse descarta o offset)
    static void printFetch(ByteBuffer buf) {
        byte type = buf.get();
        if (type == Protocol.ERROR_RESPONSE) {
            byte[] err = new byte[buf.getShort()];
            buf.get(err);
            System.out.println("  erro: " + new String(err, StandardCharsets.UTF_8));
            return;
        }
        int count = buf.getInt();
        System.out.println("  " + count + " mensagem(ns)");
        for (int i = 0; i < count; i++) {
            long offset = buf.getLong();
            byte[] msg = new byte[buf.getInt()];
            buf.get(msg);
            System.out.println("  offset " + offset + " → " + new String(msg, StandardCharsets.UTF_8));
        }
    }

    // testes da parte 3 (CREATE_TOPIC + METADATA), guardados para usar de novo
    static void createTopicAndMetadata() throws IOException {
        ByteBuffer created = send(9091, Protocol.encodeCreateTopicRequest("pagamentos", 2, (short) 2));
        byte type = created.get();
        if (type == Protocol.CREATE_TOPIC_RESPONSE) {
            System.out.println("Tópico criado!");
        } else {
            byte[] bytes = new byte[created.getShort()];
            created.get(bytes);
            System.out.println("Erro: " + new String(bytes, StandardCharsets.UTF_8));
        }

        Protocol.MetadataResult result = Protocol.decodeMetadataResponse(send(9091, Protocol.encodeMetadataRequest()));
        if (!result.isSuccess()) {
            System.out.println("Erro: " + result.getError());
            return;
        }
        for (BrokerInfo b : result.getBrokers()) {
            System.out.println(b);
        }
        for (Protocol.TopicMetadata t : result.getTopics()) {
            System.out.println("Tópico: " + t.getName());
            for (Protocol.PartitionMetadata p : t.getPartitions()) {
                System.out.println("  partição " + p.getId() + " → líder " + p.getLeader() + ", réplicas " + p.getReplicas());
            }
        }
    }
}
