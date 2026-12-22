package ma.bcloud.tp2;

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
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import ma.bcloud.Lab;
import ma.bcloud.consumer.c4_json.JsonDeserializer;
import ma.bcloud.producer.p6_json.Commande;
import ma.bcloud.producer.p6_json.JsonSerializer;

/**
 * TP2 — Mini-boutique, service Paiement : lit tp2-commandes, accepte ou refuse chaque commande,
 * publie le résultat dans tp2-paiements, puis valide les offsets APRÈS le traitement.
 * Règle métier : PAYEE si le montant est inférieur ou égal à 5 000 MAD, sinon REFUSEE.
 *
 * Lancer    : mvn compile exec:java "-Dexec.mainClass=ma.bcloud.tp2.PaiementService"
 * Arguments : [nom de l'instance] [N = crash brutal après le N-ième paiement, avant le commit]
 *             mvn compile exec:java "-Dexec.mainClass=ma.bcloud.tp2.PaiementService" "-Dexec.args=paiement-2"
 *             mvn compile exec:java "-Dexec.mainClass=ma.bcloud.tp2.PaiementService" "-Dexec.args=paiement-1 3"
 * Arrêt     : Ctrl+C
 */
public class PaiementService {

    static final double PLAFOND = 5000.0;

    public static void main(String[] args) throws Exception {
        String nom = args.length > 0 ? args[0] : "paiement-1";
        int crash = args.length > 1 ? Integer.parseInt(args[1]) : 0; // 0 = pas de crash

        Properties cprops = new Properties();
        cprops.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, Lab.BOOTSTRAP);
        cprops.put(ConsumerConfig.GROUP_ID_CONFIG, "tp2-paiement");
        cprops.put(ConsumerConfig.CLIENT_ID_CONFIG, nom); // visible dans kafka-consumer-groups --describe
        cprops.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // après un crash, le groupe redistribue les partitions au bout de 10 s (au lieu de 45 s)
        cprops.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 10000);
        // TODO TP2-3 : Désactiver le commit automatique des offsets

        Properties pprops = new Properties();
        pprops.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, Lab.BOOTSTRAP);
        pprops.put(ProducerConfig.ACKS_CONFIG, "all");

        KafkaConsumer<String, Commande> consumer = new KafkaConsumer<>(cprops,
                new StringDeserializer(), new JsonDeserializer<>(Commande.class));

        // Arrêt propre sur Ctrl+C : wakeup() interrompt poll(), puis close() quitte le groupe
        Thread principal = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            consumer.wakeup();
            try {
                principal.join();
            } catch (InterruptedException ignored) {
            }
        }));

        try (KafkaProducer<String, Commande> producer = new KafkaProducer<>(pprops,
                new StringSerializer(), new JsonSerializer<>())) {
            consumer.subscribe(List.of(CommandeProducer.TOPIC));
            System.out.printf("[%s] démarré dans le groupe tp2-paiement%n", nom);
            int traites = 0;

            while (true) {
                ConsumerRecords<String, Commande> records = consumer.poll(Duration.ofSeconds(1));
                for (ConsumerRecord<String, Commande> r : records) {
                    Commande c = r.value();
                    // TODO TP2-4 : Décider PAYEE ou REFUSEE (PLAFOND), publier une Commande avec ce statut dans tp2-paiements (même clé), afficher le résultat
                    traites++;
                    if (traites == crash) {
                        System.out.println("!!! CRASH avant le commit");
                        Runtime.getRuntime().halt(1); // arrêt brutal : pas de close(), pas de commit
                    }
                    Thread.sleep(500); // traitement volontairement lent, pour observer le groupe
                }
                // TODO TP2-5 : Après le traitement du lot (s'il n'est pas vide) : valider les offsets de façon synchrone
            }
        } catch (WakeupException e) {
            // normal : levée par wakeup() lors de l'arrêt
        } finally {
            consumer.close();
            System.out.printf("[%s] arrêté, groupe quitté%n", nom);
        }
    }
}
