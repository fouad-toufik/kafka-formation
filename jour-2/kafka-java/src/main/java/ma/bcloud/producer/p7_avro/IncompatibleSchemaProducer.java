package ma.bcloud.producer.p7_avro;

import java.util.Properties;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.StringSerializer;

import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializer;

import ma.bcloud.Lab;

/**
 * P7 (incompatible) — Tente de publier dans commandes-avro avec un schéma INCOMPATIBLE.
 *
 * Le schéma ci-dessous ajoute le champ "remise" SANS valeur par défaut.
 * En mode BACKWARD (défaut du registre), un nouveau schéma doit pouvoir lire les
 * anciens messages ; or un ancien message n'a pas de remise et le schéma ne dit pas
 * quoi mettre à la place -> le registre refuse l'enregistrement, et send() échoue
 * AVANT que le message parte vers Kafka. Le topic reste propre.
 * On utilise un GenericRecord (schéma écrit à la main) pour ne pas toucher à
 * commande.avsc ni à la classe générée.
 *
 * Lancer   : mvn compile exec:java "-Dexec.mainClass=ma.bcloud.producer.p7_avro.IncompatibleSchemaProducer"
 * Observer : "REFUSÉ par Schema Registry" ; le subject garde ses versions, le topic ne change pas.
 * Prérequis : lancer P7 avant, pour que le schéma de référence existe.
 */
public class IncompatibleSchemaProducer {

    private static final String SCHEMA_V3 = """
            {
              "type": "record", "name": "Commande", "namespace": "ma.bcloud.avro",
              "fields": [
                {"name": "id",      "type": "string"},
                {"name": "client",  "type": "string"},
                {"name": "montant", "type": "double"},
                {"name": "statut",  "type": "string"},
                {"name": "devise",  "type": "string", "default": "MAD"},
                {"name": "remise",  "type": "double"}
              ]
            }
            """;

    public static void main(String[] args) throws Exception {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, Lab.BOOTSTRAP);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class.getName());
        props.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, Lab.SCHEMA_REGISTRY);

        Schema schema = new Schema.Parser().parse(SCHEMA_V3);
        GenericRecord commande = new GenericData.Record(schema);
        commande.put("id", "CMD-1004");
        commande.put("client", "CLI-104");
        commande.put("montant", 500.0);
        commande.put("statut", "CREEE");
        commande.put("devise", "MAD");
        commande.put("remise", 10.0);

        try (KafkaProducer<String, GenericRecord> producer = new KafkaProducer<>(props)) {
            producer.send(new ProducerRecord<>("commandes-avro", "CLI-104", commande)).get();
            System.out.println("Envoyé (inattendu : le schéma aurait dû être refusé)");
        } catch (SerializationException e) {
            // levée par send() lui-même : le message n'a jamais quitté le producteur
            System.err.println("REFUSÉ par Schema Registry : " + e.getMessage());
            System.err.println("Cause : " + e.getCause());
        }
    }
}
