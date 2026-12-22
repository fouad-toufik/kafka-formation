package ma.bcloud.consumer.c5_avro;

import java.time.Duration;
import java.util.List;
import java.util.Properties;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import ma.bcloud.Lab;
// Classe GÉNÉRÉE depuis src/main/avro/commande.avsc (pas la Commande JSON de P6)
import ma.bcloud.avro.Commande;

/**
 * C5 — Lit les Commande Avro du topic commandes-avro (écrites par P7).
 * Clé : String  -> StringDeserializer
 * Valeur : Avro -> KafkaAvroDeserializer
 *
 * Pour chaque message, KafkaAvroDeserializer lit l'id du schéma (octets 1 à 4),
 * demande ce schéma à Schema Registry (une seule fois, il est ensuite gardé en cache),
 * puis décode les données binaires avec.
 *
 * Lancer   : mvn compile exec:java "-Dexec.mainClass=ma.bcloud.consumer.c5_avro.AvroConsumer"
 * Observer : les commandes de P7 s'affichent en clair ; CMD-1001 a la devise MAD par défaut.
 *            Arrêt : Ctrl+C.
 * Topic    : commandes-avro · groupe commandes-avro-app
 */
public class AvroConsumer {
    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, Lab.BOOTSTRAP);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "commandes-avro-app");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"); // 1re fois : lire depuis le début
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class.getName());
        // Adresse du registre de schémas : sans lui, impossible de décoder (le schéma n'est pas dans le message)
        props.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, Lab.SCHEMA_REGISTRY);
        // true  -> on reçoit la classe générée ma.bcloud.avro.Commande
        // false (défaut) -> on reçoit un GenericRecord (accès par nom : record.get("montant"))
        props.put(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, true);

        KafkaConsumer<String, Commande> consumer = new KafkaConsumer<>(props);

        // Arrêt propre sur Ctrl+C (même mécanisme que C1)
        Thread principal = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            consumer.wakeup();
            try {
                principal.join();
            } catch (InterruptedException ignored) {
            }
        }));

        try {
            consumer.subscribe(List.of("commandes-avro"));
            while (true) {
                for (ConsumerRecord<String, Commande> r : consumer.poll(Duration.ofSeconds(1))) {
                    Commande c = r.value();
                    // getters générés, typés : getMontant() renvoie un double, pas un Object.
                    // Message écrit avec un schéma sans devise : Avro compare le schéma d'écriture
                    // (lu dans le registre) au schéma de lecture (celui de la classe) et met devise = "MAD".
                    System.out.printf("partition %d, offset %d : %s %s %.2f %s (%s)%n",
                            r.partition(), r.offset(), c.getId(), c.getClient(), c.getMontant(),
                            c.getDevise(), c.getStatut());
                }
            }
        } catch (WakeupException e) {
            // normal : levée par wakeup() lors de l'arrêt
        } finally {
            consumer.close();
            System.out.println("Consommateur arrêté, groupe quitté.");
        }
    }
}
