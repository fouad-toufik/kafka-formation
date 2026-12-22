package ma.bcloud.producer.p5_partitionnement;

import java.util.Properties;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

import ma.bcloud.Lab;

/**
 * P5 (clé) — Messages AVEC clé : partition = hash(clé) % nombre de partitions.
 * => même clé = même partition = ordre garanti pour ce client.
 *
 * Lancer   : mvn compile exec:java "-Dexec.mainClass=ma.bcloud.producer.p5_partitionnement.KeyProducer"
 * Observer : CLI-101 -> partition 0, CLI-102 -> partition 2, CLI-103 -> partition 1, à chaque lancement.
 * Topic    : commandes-partitions (3 partitions)
 */
public class KeyProducer {
    public static void main(String[] args) throws Exception {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, Lab.BOOTSTRAP);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        String[][] evenements = {
                { "CLI-101", "CMD-1001 créée" }, { "CLI-102", "CMD-1002 créée" },
                { "CLI-101", "CMD-1001 payée" }, { "CLI-103", "CMD-1003 créée" },
                { "CLI-102", "CMD-1002 payée" }, { "CLI-101", "CMD-1001 livrée" }
        };

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (String[] e : evenements) {
                // get() : envoi synchrone, pour afficher les résultats dans l'ordre d'envoi
                RecordMetadata m = producer.send(new ProducerRecord<>("commandes-partitions", e[0], e[1])).get();
                System.out.printf("%-8s %-16s -> partition %d, offset %d%n", e[0], e[1], m.partition(), m.offset());
            }
        }
    }
}
