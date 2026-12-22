package ma.bcloud;

/**
 * Adresses du laboratoire, vues depuis le poste (ports publiés par Docker).
 * Toutes les démos les utilisent : pour un autre cluster, il suffit de les changer ici.
 */
public final class Lab {

    /** Brokers Kafka : point d'entrée du client, qui découvre ensuite tout le cluster. */
    public static final String BOOTSTRAP = "localhost:29092,localhost:39092,localhost:49092";

    /** Schema Registry (étapes P7 et C5). */
    public static final String SCHEMA_REGISTRY = "http://localhost:8081";

    private Lab() {
    }
}
