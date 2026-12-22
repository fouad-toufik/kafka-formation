package ma.bcloud.producer.p4_idempotence;

import java.time.LocalTime;
import java.util.Properties;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import ma.bcloud.Lab;

/**
 * P4 — Des DOUBLONS apparaissent quand le producteur réessaie (retries) sans idempotence.
 *
 * Lancer (SANS -q : -q masquerait les journaux WARN de Kafka, dont les ré-essais) :
 *   mvn compile exec:java "-Dexec.mainClass=ma.bcloud.producer.p4_idempotence.DoubleProducer"
 *   mvn compile exec:java "-Dexec.mainClass=ma.bcloud.producer.p4_idempotence.DoubleProducer" "-Dexec.args=idempotent"
 * Pendant l'envoi : geler un FOLLOWER de la partition (docker pause kafka-N), puis le dégeler
 *   ~40 s plus tard (docker unpause kafka-N). Voir COMMANDES-KAFKA.md, démo P4.
 *   -> le leader écrit le message mais ne peut pas l'acquitter (acks=all attend tous les ISR) ;
 *   -> au bout de request.timeout.ms (3 s), le producteur RÉ-ENVOIE le même lot ;
 *   -> quand le follower gelé sort de l'ISR, toutes les copies sont validées.
 * Observer : sans idempotence, certains messages sont écrits deux fois ; avec, aucun doublon.
 * Topic    : commandes-doublons (1 partition, RF 3, min.insync.replicas=2)
 */
public class DoubleProducer {

    public static void main(String[] args) throws Exception {
        boolean idempotent = args.length > 0 && args[0].equalsIgnoreCase("idempotent");
        String prefixe = idempotent ? "idem" : "non-idem";

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, Lab.BOOTSTRAP);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, idempotent); // <- LE paramètre de la démo
        props.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE); // réessaie sans limite...
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 1); // ...en gardant l'ordre
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 3000); // 3 s sans réponse => nouvel essai
        props.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 500);
        // laisse le temps au follower gelé de sortir de l'ISR
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120_000);

        System.out.printf("%n=== Producteur %s ===%n", idempotent ? "IDEMPOTENT" : "NON idempotent");

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 1; i <= 30; i++) {
                String valeur = prefixe + "-CMD-" + (1000 + i);
                long envoi = System.currentTimeMillis();
                producer.send(new ProducerRecord<>("commandes-doublons", "CMD-" + (1000 + i), valeur), (m, e) -> {
                    long duree = System.currentTimeMillis() - envoi;
                    if (e != null) {
                        System.err.printf("%s ÉCHEC %s : %s%n", LocalTime.now(), valeur, e);
                    } else {
                        System.out.printf("%s OK    %s -> offset %d (acquitté en %d ms%s)%n",
                                LocalTime.now(), valeur, m.offset(), duree,
                                duree > 3000 ? ", APRÈS RÉ-ESSAIS !" : "");
                    }
                });
                System.out.printf("%s envoi %s%n", LocalTime.now(), valeur);
                Thread.sleep(1000); // un message par seconde
            }
        }
    }
}
