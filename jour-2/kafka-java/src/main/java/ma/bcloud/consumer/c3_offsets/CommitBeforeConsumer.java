package ma.bcloud.consumer.c3_offsets;

import java.time.Duration;
import java.util.List;
import java.util.Properties;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import ma.bcloud.Lab;

/**
 * C3 (avant) — Commit MANUEL avant le traitement => at-most-once (au plus une fois).
 * Kafka ne sait pas ce que l'application a TRAITÉ, seulement ce qu'elle a COMMITÉ.
 *
 * Argument (facultatif) : N -> simule un crash brutal (comme kill -9) au N-ième message d'un lot.
 *
 * Lancer :
 *   mvn compile exec:java "-Dexec.mainClass=ma.bcloud.consumer.c3_offsets.CommitBeforeConsumer" "-Dexec.args=3"
 *       -> commit de TOUT le lot, traite 2 messages, crash au 3e
 *   mvn compile exec:java "-Dexec.mainClass=ma.bcloud.consumer.c3_offsets.CommitBeforeConsumer"
 *       -> ne relit PAS la fin du lot : messages PERDUS (pas de doublon)
 * Observer : après le crash, la fin du lot n'est pas relue : messages perdus, aucun doublon.
 * Topic    : commandes · groupe commandes-commit-avant
 *
 * Voir la position du groupe et rejouer depuis le début : COMMANDES-KAFKA.md, démo C3.
 * Pour rejouer, le groupe doit être INACTIF (consommateur arrêté depuis plus de
 * session.timeout.ms = 10 s), sinon Kafka refuse : "... can only be reset if the group is inactive".
 */
public class CommitBeforeConsumer {
    public static void main(String[] args) throws Exception {
        int crash = args.length > 0 ? Integer.parseInt(args[0]) : 0; // 0 = pas de crash

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, Lab.BOOTSTRAP);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "commandes-commit-avant");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        // On désactive le commit automatique : plus aucun commit sans appel explicite
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        // Pour la démo : après un crash, le groupe attend session.timeout.ms avant de
        // redonner les partitions (45 s par défaut). 10 s pour ne pas attendre au redémarrage.
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 10000);

        System.out.printf("=== Commit AVANT le traitement%s ===%n",
                crash > 0 ? " | crash au message n°" + crash : "");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of("commandes"));

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                if (records.isEmpty())
                    continue;
                System.out.printf("--- lot de %d messages reçu%n", records.count());

                // on valide TOUT le lot AVANT de l'avoir traité
                consumer.commitSync();
                System.out.println("--- COMMIT fait (avant traitement)");

                int compteur = 0; // position dans le lot
                for (ConsumerRecord<String, String> r : records) {
                    compteur++;
                    if (compteur == crash) { // crash au N-ième message du lot
                        System.out.printf("!!! CRASH pendant le traitement de partition %d, offset %d%n",
                                r.partition(), r.offset());
                        Runtime.getRuntime().halt(1); // arrêt brutal : pas de close(), pas de commit
                    }
                    Thread.sleep(1000); // traitement "long" (1 s par message)
                    System.out.printf("traité : %-9s %-18s (partition %d, offset %d)%n",
                            r.key(), r.value(), r.partition(), r.offset());
                }
            }
        }
    }
}
