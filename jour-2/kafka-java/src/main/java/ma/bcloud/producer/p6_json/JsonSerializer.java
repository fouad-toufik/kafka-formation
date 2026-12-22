package ma.bcloud.producer.p6_json;

import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Serializer;

import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Kafka ne transporte que des OCTETS (byte[]).
 * Un Serializer transforme l'objet Java en byte[] avant l'envoi : ici objet -> JSON -> byte[].
 */
public class JsonSerializer<T> implements Serializer<T> {

    private final ObjectMapper mapper = new ObjectMapper();

    @Override
    public byte[] serialize(String topic, T objet) {
        if (objet == null) {
            return null;
        }
        try {
            return mapper.writeValueAsBytes(objet);
        } catch (Exception e) {
            throw new SerializationException("Impossible de convertir en JSON : " + objet, e);
        }
    }
}
