package ma.bcloud.consumer.c4_json;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Properties;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.RecordDeserializationException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;

import ma.bcloud.Lab;
import ma.bcloud.producer.p6_json.Commande;

/**
 * C4 — Lit les Commande JSON du topic commandes-json.
 * Clé : String  -> StringDeserializer
 * Valeur : JSON -> JsonDeserializer<Commande>
 * Message illisible ("poison pill") : copié dans la DLQ (dead letter queue), puis sauté.
 *
 * Lancer   : mvn compile exec:java "-Dexec.mainClass=ma.bcloud.consumer.c4_json.JsonConsumer"
 * Observer : les commandes de P6 s'affichent ; puis envoyer un message qui n'est pas du JSON
 *            (COMMANDES-KAFKA.md, démo C4) : il part dans commandes-json-dlq et la lecture continue.
 *            Arrêt : Ctrl+C.
 * Topics   : commandes-json, commandes-json-dlq · groupe commandes-json-app
 */
public class JsonConsumer {

    private static final String TOPIC_DLQ = "commandes-json-dlq";

    public static void main(String[] args) throws Exception {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, Lab.BOOTSTRAP);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "commandes-json-app");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"); // 1re fois : lire depuis le début
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "15000"); // 15 s
        props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, "5000");

        // Producteur de la DLQ : en octets bruts, car le message n'est justement pas
        // convertible en Commande
        Properties dlqProps = new Properties();
        dlqProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, Lab.BOOTSTRAP);

        // les deserializers sont passés en objets (JsonDeserializer a besoin de la classe cible)
        KafkaConsumer<String, Commande> consumer = new KafkaConsumer<>(props,
                new StringDeserializer(), new JsonDeserializer<>(Commande.class));

        // Arrêt propre sur Ctrl+C (même mécanisme que C1)
        Thread principal = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            consumer.wakeup();
            try {
                principal.join();
            } catch (InterruptedException ignored) {
            }
        }));

        try (KafkaProducer<byte[], byte[]> dlqProducer = new KafkaProducer<>(dlqProps,
                new ByteArraySerializer(), new ByteArraySerializer())) {

            consumer.subscribe(List.of("commandes-json"));
            while (true) {
                try {
                    ConsumerRecords<String, Commande> records = consumer.poll(Duration.ofSeconds(1));
                    if (!records.isEmpty()) {
                        System.out.printf("--- lot de %d messages reçu%n", records.count());
                    }
                    for (ConsumerRecord<String, Commande> r : records) {
                        Commande c = r.value();
                        System.out.printf("partition %d, offset %d : %s %s %.2f MAD (%s)%n",
                                r.partition(), r.offset(), c.id(), c.client(), c.montant(), c.statut());
                    }
                } catch (RecordDeserializationException e) {
                    // 1) copier le message dans la DLQ ; get() attend la confirmation : si l'envoi
                    // échoue, on s'arrête ici sans sauter le message (il n'est donc pas perdu)
                    dlqProducer.send(versDlq(e)).get();
                    System.err.printf("Message illisible envoyé dans %s : %s offset %d%n",
                            TOPIC_DLQ, e.topicPartition(), e.offset());
                    // 2) seulement ensuite, passer au message suivant
                    consumer.seek(e.topicPartition(), e.offset() + 1);
                }
            }
        } catch (WakeupException e) {
            // normal : levée par wakeup() lors de l'arrêt
        } finally {
            consumer.close();
            System.out.println("Consommateur arrêté, groupe quitté.");
        }
    }

    /** Même clé, même valeur et mêmes headers que l'original, plus sa provenance et la cause de l'erreur. */
    private static ProducerRecord<byte[], byte[]> versDlq(RecordDeserializationException e) {
        ProducerRecord<byte[], byte[]> record = new ProducerRecord<>(TOPIC_DLQ, null,
                octets(e.keyBuffer()), octets(e.valueBuffer()), e.headers());
        ajouterHeader(record, "dlq.topic", e.topicPartition().topic());
        ajouterHeader(record, "dlq.partition", String.valueOf(e.topicPartition().partition()));
        ajouterHeader(record, "dlq.offset", String.valueOf(e.offset()));
        ajouterHeader(record, "dlq.erreur", String.valueOf(e.getCause()));
        return record;
    }

    private static void ajouterHeader(ProducerRecord<byte[], byte[]> record, String nom, String valeur) {
        record.headers().add(nom, valeur.getBytes(StandardCharsets.UTF_8));
    }

    private static byte[] octets(ByteBuffer buffer) {
        if (buffer == null) {
            return null; // ex. message sans clé
        }
        byte[] octets = new byte[buffer.remaining()];
        buffer.duplicate().get(octets);
        return octets;
    }
}
