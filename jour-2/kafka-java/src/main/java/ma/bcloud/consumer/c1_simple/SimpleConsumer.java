package ma.bcloud.consumer.c1_simple;

import java.time.Duration;
import java.util.List;
import java.util.Properties;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

import ma.bcloud.Lab;

/**
 * C1 — Consommateur minimal : lit le topic "commandes" en boucle.
 *
 * Modèle PULL : ce n'est pas Kafka qui pousse les messages vers le consommateur,
 * c'est le consommateur qui les demande (poll), à son rythme.
 * Lire un message ne le supprime PAS : il reste dans le topic (durée de rétention)
 * et d'autres groupes peuvent le relire.
 *
 * Lancer   : mvn compile exec:java "-Dexec.mainClass=ma.bcloud.consumer.c1_simple.SimpleConsumer"
 * Observer : 1er lancement -> tous les messages de P1 ; relancement -> rien de nouveau
 *            (le groupe reprend à son offset validé). Arrêt : Ctrl+C.
 * Topic    : commandes · groupe commandes-app
 */
public class SimpleConsumer {
    public static void main(String[] args) {
        Properties props = new Properties();

        // Point d'entrée dans le cluster : le client découvre ensuite tous les brokers
        // (et les leaders des partitions) grâce aux métadonnées.
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, Lab.BOOTSTRAP);

        // Désérialisation : l'inverse du producteur. Kafka stocke des OCTETS ;
        // on utilise le deserializer qui correspond au serializer du producteur
        // (StringSerializer côté producteur -> StringDeserializer côté consommateur).
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        // Consumer Group : les consommateurs qui ont le même group.id se PARTAGENT les partitions
        // (une partition n'est lue que par UN consommateur du groupe).
        // Kafka mémorise la position de lecture (offset) PAR GROUPE, dans le topic interne
        // __consumer_offsets. Un autre group.id relit tout, indépendamment.
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "commandes-app");

        // Où commencer quand le groupe n'a AUCUN offset enregistré (premier démarrage) :
        //   "earliest" -> depuis le début de la partition
        //   "latest"   -> seulement les nouveaux messages (valeur par défaut)
        // Ensuite ce paramètre est ignoré : le groupe reprend là où il s'était arrêté.
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        // Non écrit ici, donc valeurs par défaut :
        //   enable.auto.commit=true, auto.commit.interval.ms=5000
        //   -> toutes les 5 s, pendant poll(), le consommateur enregistre (commit) sa position.
        //   C'est pour ça qu'au redémarrage il ne relit pas les messages déjà lus.

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);

        // Arrêt propre sur Ctrl+C : wakeup() interrompt poll() (WakeupException), puis close()
        // fait quitter le groupe tout de suite. Sans ça, le groupe attendrait session.timeout.ms
        // (45 s) avant de redonner les partitions à un autre membre.
        Thread principal = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            consumer.wakeup();
            try {
                principal.join();
            } catch (InterruptedException ignored) {
            }
        }));

        try {
            // subscribe : on s'abonne à un TOPIC ; c'est le groupe qui décide quelles partitions
            // ce consommateur reçoit (et les redistribue si un membre arrive ou part = rebalancing).
            consumer.subscribe(List.of("commandes"));

            // Boucle de consommation : un consommateur passe sa vie à appeler poll().
            // Deux contrôles de "vie" distincts :
            //  - heartbeats envoyés en arrière-plan (toutes les 3 s) : sans heartbeat pendant
            //    session.timeout.ms (45 s) -> consommateur MORT (crash)
            //  - temps entre deux poll() de NOTRE code : au-delà de max.poll.interval.ms (5 min)
            //    -> consommateur BLOQUÉ (traitement trop long)
            // Dans les deux cas il est exclu du groupe et ses partitions sont redistribuées.
            while (true) {
                // poll : "donne-moi les nouveaux messages" ; attend au plus 1 s s'il n'y a rien.
                // Renvoie un LOT (0 à max.poll.records = 500 par défaut), de une ou plusieurs partitions.
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));

                for (ConsumerRecord<String, String> r : records) {
                    // L'ordre est garanti DANS une partition, pas entre partitions.
                    System.out.printf("%-8s %-18s <- partition %d, offset %d%n",
                            r.key(), r.value(), r.partition(), r.offset());
                }
            }
        } catch (WakeupException e) {
            // normal : levée par wakeup() lors de l'arrêt
        } finally {
            consumer.close(); // quitte le groupe proprement (+ commit des offsets)
            System.out.println("Consommateur arrêté, groupe quitté.");
        }
    }
}
