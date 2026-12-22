package ma.bcloud.consumer.c4_json;

import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;

import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * L'inverse du JsonSerializer : byte[] -> JSON -> objet Java.
 * Il faut lui dire en quelle classe convertir (ex. Commande.class).
 */
public class JsonDeserializer<T> implements Deserializer<T> {

    private final ObjectMapper mapper = new ObjectMapper();
    private final Class<T> type;

    public JsonDeserializer(Class<T> type) {
        this.type = type;
    }

    @Override
    public T deserialize(String topic, byte[] octets) {
        if (octets == null) {
            return null;
        }
        try {
            return mapper.readValue(octets, type);
        } catch (Exception e) {
            throw new SerializationException("JSON invalide pour " + type.getSimpleName() + " : "
                    + new String(octets), e);
        }
    }
}
