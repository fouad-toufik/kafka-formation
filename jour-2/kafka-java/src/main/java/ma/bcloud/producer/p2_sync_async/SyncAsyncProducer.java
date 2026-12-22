package ma.bcloud.producer.p2_sync_async;

import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import ma.bcloud.Lab;

/**
 * P2 — Envoi synchrone ou asynchrone : comparaison du débit sur 10 000 messages.
 *
 * Lancer   : mvn compile exec:java "-Dexec.mainClass=ma.bcloud.producer.p2_sync_async.SyncAsyncProducer" "-Dexec.args=sync"
 *            mvn compile exec:java "-Dexec.mainClass=ma.bcloud.producer.p2_sync_async.SyncAsyncProducer" "-Dexec.args=async"
 * Observer : le mode sync attend la réponse de CHAQUE message : il est beaucoup plus lent.
 * Topic    : commandes-perf (3 partitions)
 */
public class SyncAsyncProducer {
    public static void main(String[] args) throws Exception {
        String mode = args.length > 0 ? args[0] : "async";
        int n = 10_000;

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, Lab.BOOTSTRAP);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.LINGER_MS_CONFIG, 0);

        AtomicInteger erreurs = new AtomicInteger();
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            // Échauffement : récupère les métadonnées avant de chronométrer
            producer.send(new ProducerRecord<>("commandes-perf", "warmup", "warmup")).get();

            long debut = System.currentTimeMillis();
            for (int i = 0; i < n; i++) {
                ProducerRecord<String, String> r = new ProducerRecord<>("commandes-perf",
                        "CLI-" + (100 + i % 100), "CMD-" + (10_000 + i));
                if (mode.equals("sync")) {
                    producer.send(r).get(); // attend la réponse à CHAQUE message
                } else {
                    producer.send(r, (m, e) -> {
                        if (e != null)
                            erreurs.incrementAndGet();
                    });
                }
            }
            producer.flush(); // attend toutes les réponses
            long duree = System.currentTimeMillis() - debut;
            System.out.printf("Mode %s : %d messages en %d ms (%.0f msg/s), erreurs = %d%n",
                    mode, n, duree, n * 1000.0 / duree, erreurs.get());
        }
    }
}
