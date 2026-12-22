package ma.bcloud.producer.p5_partitionnement;

import java.util.Properties;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

import ma.bcloud.Lab;

/**
 * P5 (sans clé) — Messages SANS clé (clé = null) : "sticky partitioner".
 * Le producteur reste sur une partition jusqu'à y avoir envoyé environ batch.size octets, puis change.
 *
 * Lancer   : mvn compile exec:java "-Dexec.mainClass=ma.bcloud.producer.p5_partitionnement.KeyLessProducer"
 * Observer : les messages changent de partition tous les 2 ou 3 messages (pas un par un, pas au hasard).
 * Topic    : commandes-partitions (3 partitions)
 */
public class KeyLessProducer {
    public static void main(String[] args) throws Exception {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, Lab.BOOTSTRAP);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        // batch.size = taille max (en octets) d'un lot de messages pour une partition.
        // Défaut : 16384 (16 Ko) -> nos 15 petits messages iraient TOUS dans la même partition.
        // Avec 100 octets, le producteur change de partition tous les 2 ou 3 messages : on voit le mécanisme.
        // (Valeur pour la démo uniquement : en production, des lots si petits réduisent le débit.)
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 100);

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 1; i <= 15; i++) {
                String valeur = "visite-" + i; // événement sans clé : une visite sur le site
                RecordMetadata m = producer.send(new ProducerRecord<>("commandes-partitions", null, valeur)).get();
                System.out.printf("%-10s -> partition %d, offset %d%n", valeur, m.partition(), m.offset());
            }
        }
    }
}
