package ma.bcloud.tp2;

import java.time.Duration;
import java.util.List;
import java.util.Properties;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

import ma.bcloud.Lab;
import ma.bcloud.consumer.c4_json.JsonDeserializer;
import ma.bcloud.producer.p6_json.Commande;

/**
 * TP2 — Mini-boutique, service Notification : lit tp2-paiements et affiche le message envoyé au client.
 * Commit automatique (valeur par défaut) : ici, perdre ou répéter un message n'a pas de conséquence grave.
 *
 * Lancer : mvn compile exec:java "-Dexec.mainClass=ma.bcloud.tp2.NotificationService"
 * Arrêt  : Ctrl+C
 */
public class NotificationService {
    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, Lab.BOOTSTRAP);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "tp2-notification");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        KafkaConsumer<String, Commande> consumer = new KafkaConsumer<>(props,
                new StringDeserializer(), new JsonDeserializer<>(Commande.class));

        // Arrêt propre sur Ctrl+C
        Thread principal = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            consumer.wakeup();
            try {
                principal.join();
            } catch (InterruptedException ignored) {
            }
        }));

        try {
            // TODO TP2-6 : S'abonner à tp2-paiements, puis en boucle : poll() et, pour chaque paiement, afficher "Message à <client> : votre commande <id> de <montant> MAD est payée / est refusée"
        } catch (WakeupException e) {
            // normal : levée par wakeup() lors de l'arrêt
        } finally {
            consumer.close();
            System.out.println("Notification arrêté, groupe quitté.");
        }
    }
}
