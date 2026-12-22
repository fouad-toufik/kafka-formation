package ma.bcloud.producer.p5_partitionnement;

import java.util.Map;

import org.apache.kafka.clients.producer.Partitioner;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.utils.Utils;

/**
 * Partitioner personnalisé (démo P5-vip) :
 * clés "VIP-*" -> partition 0 (réservée) ; les autres -> hash sur les partitions 1..N-1.
 * Toutes les clés de la démo sont renseignées (une clé null provoquerait une erreur ici).
 */
public class VipPartitioner implements Partitioner {

    @Override
    public int partition(String topic, Object key, byte[] keyBytes, Object value, byte[] valueBytes, Cluster cluster) {
        int nbPartitions = cluster.partitionCountForTopic(topic);
        if (key.toString().startsWith("VIP-")) {
            return 0;
        }
        return 1 + Utils.toPositive(Utils.murmur2(keyBytes)) % (nbPartitions - 1);
    }

    @Override
    public void configure(Map<String, ?> configs) {
    }

    @Override
    public void close() {
    }
}
