package ma.bcloud.producer.p5_partitionnement;

import java.util.Properties;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

import ma.bcloud.Lab;

/**
 * P5 (VIP) — Partitioner personnalisé (VipPartitioner) :
 * clients "VIP-*" -> partition 0, les autres clients -> partitions 1 et 2.
 *
 * Lancer   : mvn compile exec:java "-Dexec.mainClass=ma.bcloud.producer.p5_partitionnement.VipProducer"
 * Observer : VIP-01 et VIP-02 -> partition 0 ; CLI-101 et CLI-102 -> partition 1 ; CLI-103 -> partition 2.
 * Topic    : commandes-partitions (3 partitions)
 */
public class VipProducer {
    public static void main(String[] args) throws Exception {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, Lab.BOOTSTRAP);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.PARTITIONER_CLASS_CONFIG, VipPartitioner.class.getName());

        String[][] evenements = {
                { "CLI-101", "CMD-1001 créée" }, { "VIP-01", "CMD-2001 créée" },
                { "CLI-103", "CMD-1003 créée" }, { "VIP-02", "CMD-2002 créée" },
                { "CLI-102", "CMD-1002 créée" }, { "VIP-01", "CMD-2001 payée" }
        };

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (String[] e : evenements) {
                RecordMetadata m = producer.send(new ProducerRecord<>("commandes-partitions", e[0], e[1])).get();
                System.out.printf("%-8s %-16s -> partition %d, offset %d%n", e[0], e[1], m.partition(), m.offset());
            }
        }
    }
}
