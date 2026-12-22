package ma.bcloud.consumer.c2_groupe;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Properties;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.RangeAssignor;
import org.apache.kafka.clients.consumer.RoundRobinAssignor;
import org.apache.kafka.clients.consumer.StickyAssignor;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

import ma.bcloud.Lab;

/**
 * C2 — Consumer Group : plusieurs instances avec le MÊME group.id se partagent
 * les partitions du topic "commandes" (3 partitions).
 *
 * Lancer (un terminal par instance) :
 *   mvn compile exec:java "-Dexec.mainClass=ma.bcloud.consumer.c2_groupe.GroupConsumer" "-Dexec.args=C1"
 *   mvn compile exec:java "-Dexec.mainClass=ma.bcloud.consumer.c2_groupe.GroupConsumer" "-Dexec.args=C2"
 *   mvn compile exec:java "-Dexec.mainClass=ma.bcloud.consumer.c2_groupe.GroupConsumer" "-Dexec.args=C3"
 * Autre groupe (relit tout, indépendamment) :
 *   mvn compile exec:java "-Dexec.mainClass=ma.bcloud.consumer.c2_groupe.GroupConsumer" "-Dexec.args=X1 autre-groupe"
 *
 * 3e argument (facultatif) = stratégie de redistribution des partitions :
 *   range       -> RangeAssignor             (eager : tout le monde rend TOUT)
 *   roundrobin  -> RoundRobinAssignor        (eager)
 *   sticky      -> StickyAssignor            (eager, mais garde les mêmes partitions)
 *   cooperative -> CooperativeStickyAssignor (incrémental : seules les partitions qui bougent sont retirées)
 *   ex. : "-Dexec.args=C1 commandes-groupe cooperative"
 * Toutes les instances d'un groupe doivent utiliser la même stratégie :
 * arrêter toutes les instances avant d'en changer.
 *
 * Observer : à chaque arrivée ou départ (Ctrl+C), les lignes "partitions RETIRÉES / REÇUES".
 * Topic    : commandes · groupe commandes-groupe (par défaut)
 */
public class GroupConsumer {
    public static void main(String[] args) {
        String nom = args.length > 0 ? args[0] : "C1";                     // nom de l'instance (affichage)
        String groupe = args.length > 1 ? args[1] : "commandes-groupe";
        String strategie = args.length > 2 ? args[2] : "defaut";

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, Lab.BOOTSTRAP);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupe);
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, nom); // visible dans kafka-consumer-groups --describe
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        // Stratégie de redistribution des partitions
        switch (strategie) {
            case "range" -> props.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG,
                    RangeAssignor.class.getName());
            case "roundrobin" -> props.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG,
                    RoundRobinAssignor.class.getName());
            case "sticky" -> props.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG,
                    StickyAssignor.class.getName());
            case "cooperative" -> props.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG,
                    CooperativeStickyAssignor.class.getName());
            case "defaut" -> { } // défaut Kafka : [RangeAssignor, CooperativeStickyAssignor] -> Range
            default -> throw new IllegalArgumentException("Stratégie inconnue : " + strategie
                    + " (range | roundrobin | sticky | cooperative)");
        }

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);

        // Arrêt propre sur Ctrl+C : wakeup() interrompt poll() (WakeupException), puis close()
        // fait quitter le groupe tout de suite -> les autres reçoivent ses partitions sans attendre.
        // Sans ça, le groupe attendrait session.timeout.ms (45 s) avant de redistribuer.
        Thread principal = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            consumer.wakeup(); // en premier : l'arrêt propre ne doit pas dépendre de l'affichage
            System.out.printf("[%s] arrêt demandé...%n", nom);
            try {
                principal.join();
            } catch (InterruptedException ignored) {
            }
        }));

        // Le listener est appelé à chaque REBALANCING (un membre arrive ou part)
        ConsumerRebalanceListener listener = new ConsumerRebalanceListener() {
            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                if (!partitions.isEmpty())
                    System.out.printf("[%s] partitions RETIRÉES : %s%n", nom, numeros(partitions));
            }

            // En mode eager : "partitions" = TOUTES les partitions attribuées.
            // En mode incrémental (cooperative) : seulement les NOUVELLES
            // -> on affiche aussi consumer.assignment() = ce que l'instance détient au total.
            @Override
            public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                if (partitions.isEmpty() && !consumer.assignment().isEmpty())
                    return; // rien de nouveau : on n'encombre pas l'affichage
                System.out.printf("[%s] partitions REÇUES   : %s -> détient : %s%n",
                        nom, numeros(partitions), numeros(consumer.assignment()));
            }
        };

        try {
            consumer.subscribe(List.of("commandes"), listener);
            System.out.printf("[%s] démarré dans le groupe \"%s\" (stratégie : %s)%n", nom, groupe, strategie);

            while (true) {
                for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofSeconds(1))) {
                    System.out.printf("[%s] %-9s %-18s <- partition %d, offset %d%n",
                            nom, r.key(), r.value(), r.partition(), r.offset());
                }
            }
        } catch (WakeupException e) {
            // normal : levée par wakeup() lors de l'arrêt
        } finally {
            consumer.close(); // quitte le groupe proprement (+ commit des offsets)
            System.out.printf("[%s] a quitté le groupe%n", nom);
        }
    }

    static List<Integer> numeros(Collection<TopicPartition> partitions) {
        return partitions.stream().map(TopicPartition::partition).sorted().toList();
    }
}
