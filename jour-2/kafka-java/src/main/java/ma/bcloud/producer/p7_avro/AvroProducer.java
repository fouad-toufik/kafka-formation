package ma.bcloud.producer.p7_avro;

import java.util.Properties;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import ma.bcloud.Lab;
// Classe GÉNÉRÉE depuis src/main/avro/commande.avsc (pas la Commande JSON de P6)
import ma.bcloud.avro.Commande;

/**
 * P7 — Envoie des objets Commande en Avro (binaire + schéma enregistré dans Schema Registry).
 * Clé : String (le client)  -> StringSerializer
 * Valeur : Commande         -> KafkaAvroSerializer
 *
 * Au premier envoi, KafkaAvroSerializer enregistre le schéma dans Schema Registry
 * sous le subject "commandes-avro-value" et reçoit un id. Chaque message contient
 * ensuite : 1 octet magique (0) + l'id du schéma (4 octets) + les données Avro.
 * Le schéma lui-même ne voyage pas dans le message.
 *
 * Lancer   : mvn compile exec:java "-Dexec.mainClass=ma.bcloud.producer.p7_avro.AvroProducer"
 * Observer : le subject commandes-avro-value apparaît dans le registre ;
 *            le consommateur console simple affiche des octets illisibles.
 * Topic    : commandes-avro (3 partitions)
 */
public class AvroProducer {
    public static void main(String[] args) throws Exception {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, Lab.BOOTSTRAP);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class.getName());
        // Adresse du registre de schémas (API REST)
        props.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, Lab.SCHEMA_REGISTRY);

        // Builder généré : il vérifie que tous les champs obligatoires sont renseignés.
        // devise a une valeur par défaut : si on ne l'indique pas, elle vaut "MAD".
        Commande[] commandes = {
                Commande.newBuilder().setId("CMD-1001").setClient("CLI-101").setMontant(250.0).setStatut("CREEE").build(),
                Commande.newBuilder().setId("CMD-1002").setClient("CLI-102").setMontant(99.9).setStatut("CREEE").setDevise("EUR").build(),
                Commande.newBuilder().setId("CMD-1001").setClient("CLI-101").setMontant(250.0).setStatut("PAYEE").build(),
                Commande.newBuilder().setId("CMD-1003").setClient("CLI-103").setMontant(1200.0).setStatut("CREEE").setDevise("USD").build(),
                Commande.newBuilder().setId("CMD-1001").setClient("CLI-101").setMontant(250.0).setStatut("LIVREE").build()
        };

        try (KafkaProducer<String, Commande> producer = new KafkaProducer<>(props)) {
            for (Commande c : commandes) {
                RecordMetadata m = producer.send(new ProducerRecord<>("commandes-avro", c.getClient(), c)).get();
                System.out.printf("%s -> partition %d, offset %d%n", c, m.partition(), m.offset());
            }
        }
    }
}
