package ma.bcloud.producer.p1_simple;

import java.util.Properties;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import ma.bcloud.Lab;

/**
 * P1 — Producteur minimal : send() est asynchrone, la réponse arrive dans une callback.
 *
 * Lancer   : mvn compile exec:java "-Dexec.mainClass=ma.bcloud.producer.p1_simple.CommandProducer"
 * Observer : toutes les lignes "send() a rendu la main" s'affichent AVANT les réponses du broker ;
 *            les événements d'un même client arrivent toujours dans la même partition.
 * Topic    : commandes (3 partitions) — commandes Kafka dans COMMANDES-KAFKA.md
 */
public class CommandProducer {

    public static void main(String[] args) {

        Properties config = new Properties();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, Lab.BOOTSTRAP);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        // linger.ms : temps d'attente pour remplir un lot avant de l'envoyer (7 s, pour la démo)
        config.put(ProducerConfig.LINGER_MS_CONFIG, "7000");

        // clé = client, valeur = ce qui arrive à sa commande
        String[][] evenements = {
                { "CLI-101", "CMD-1001 créée" }, { "CLI-102", "CMD-1002 créée" },
                { "CLI-101", "CMD-1001 payée" }, { "CLI-103", "CMD-1003 créée" },
                { "CLI-102", "CMD-1002 payée" }, { "CLI-101", "CMD-1001 expédiée" },
                { "CLI-103", "CMD-1003 payée" }, { "CLI-101", "CMD-1001 livrée" }
        };

        // try-with-resources : close() est appelé à la fin du bloc. close() envoie les messages
        // encore en attente et attend leurs acquittements. Sans close(), le programme peut
        // s'arrêter avant que les messages partent (ils attendent jusqu'à linger.ms = 7 s).
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(config)) {
            for (String[] e : evenements) {
                ProducerRecord<String, String> record = new ProducerRecord<>("commandes", e[0], e[1]);
                // send() dépose le message dans un lot et rend la main tout de suite.
                // La callback s'exécute plus tard, quand le broker a répondu.
                producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        System.err.println("ÉCHEC " + record.key() + " : " + exception.getMessage());
                    } else {
                        System.out.printf("%-8s %-18s -> partition %d, offset %d%n",
                                record.key(), record.value(), metadata.partition(), metadata.offset());
                    }
                });
                System.out.println("send() a rendu la main pour : " + e[0] + " / " + e[1]);
            }
            System.out.println("--- boucle terminée : close() envoie les lots et attend les réponses");
        }
        System.out.println("FIN");
    }
}
