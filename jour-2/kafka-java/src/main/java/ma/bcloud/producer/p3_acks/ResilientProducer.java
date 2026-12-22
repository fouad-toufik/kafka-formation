package ma.bcloud.producer.p3_acks;

import java.time.LocalTime;
import java.util.Properties;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import ma.bcloud.Lab;

/**
 * P3 — acks=all et timeouts : le producteur survit à la panne d'un broker.
 *
 * Lancer   : mvn compile exec:java "-Dexec.mainClass=ma.bcloud.producer.p3_acks.ResilientProducer"
 * Pendant l'envoi (un paiement par seconde, 60 s) : arrêter puis redémarrer le leader d'une partition
 *            (docker stop kafka-N / docker start kafka-N, voir COMMANDES-KAFKA.md).
 * Observer : quelques secondes de pause, puis les envois reprennent avec le nouveau leader, sans perte.
 * Topic    : paiements (3 partitions, RF 3)
 */
public class ResilientProducer {
    public static void main(String[] args) throws Exception {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, Lab.BOOTSTRAP);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true); // déjà le défaut, écrit pour être visible
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5000); // 5 s par requête
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 10000); // abandon au bout de 10 s

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 1; i <= 60; i++) {
                String cle = "CMD-" + (1001 + i % 3); // trois commandes
                String valeur = "paiement-" + i;
                producer.send(new ProducerRecord<>("paiements", cle, valeur), (m, e) -> {
                    if (e != null) {
                        System.err.printf("%s ÉCHEC %s : %s%n", LocalTime.now(), valeur, e);
                    } else {
                        System.out.printf("%s OK    %s -> partition %d, offset %d%n",
                                LocalTime.now(), valeur, m.partition(), m.offset());
                    }
                });
                System.out.printf("%s envoi %s%n", LocalTime.now(), valeur);
                Thread.sleep(1000); // un paiement par seconde
            }
        }
    }
}
