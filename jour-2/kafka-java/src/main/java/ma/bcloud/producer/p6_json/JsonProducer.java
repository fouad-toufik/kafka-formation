package ma.bcloud.producer.p6_json;

import java.util.Properties;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

import ma.bcloud.Lab;

/**
 * P6 — Envoie des objets Commande en JSON.
 * Clé : String (le client)  -> StringSerializer
 * Valeur : Commande         -> JsonSerializer (notre serializer)
 *
 * Lancer   : mvn compile exec:java "-Dexec.mainClass=ma.bcloud.producer.p6_json.JsonProducer"
 * Observer : avec le consommateur console, la valeur est du JSON lisible : {"id":"CMD-1001",...}
 * Topic    : commandes-json (3 partitions)
 */
public class JsonProducer {
    public static void main(String[] args) throws Exception {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, Lab.BOOTSTRAP);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class.getName());

        Commande[] commandes = {
                new Commande("CMD-1001", "CLI-101", 250.0, "CREEE"),
                new Commande("CMD-1002", "CLI-102", 99.9, "CREEE"),
                new Commande("CMD-1001", "CLI-101", 250.0, "PAYEE"),
                new Commande("CMD-1003", "CLI-103", 1200.0, "CREEE"),
                new Commande("CMD-1001", "CLI-101", 250.0, "LIVREE")
        };

        try (KafkaProducer<String, Commande> producer = new KafkaProducer<>(props)) {
            for (Commande c : commandes) {
                RecordMetadata m = producer.send(new ProducerRecord<>("commandes-json", c.client(), c)).get();
                System.out.printf("%s -> partition %d, offset %d%n", c, m.partition(), m.offset());
            }
        }
    }
}
