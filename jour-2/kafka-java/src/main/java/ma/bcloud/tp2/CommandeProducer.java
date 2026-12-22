package ma.bcloud.tp2;

import java.util.Properties;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import ma.bcloud.Lab;
import ma.bcloud.producer.p6_json.Commande;
import ma.bcloud.producer.p6_json.JsonSerializer;

/**
 * TP2 — Mini-boutique, service Commandes : publie un lot de 10 commandes dans tp2-commandes.
 * Clé = client (toutes les commandes d'un client restent dans la même partition), valeur = Commande en JSON.
 *
 * Lancer   : mvn compile exec:java "-Dexec.mainClass=ma.bcloud.tp2.CommandeProducer"
 * Argument : numéro de la première commande (défaut 1001), pour publier un nouveau lot :
 *            mvn compile exec:java "-Dexec.mainClass=ma.bcloud.tp2.CommandeProducer" "-Dexec.args=2001"
 */
public class CommandeProducer {

    static final String TOPIC = "tp2-commandes";

    public static void main(String[] args) {
        int premiere = args.length > 0 ? Integer.parseInt(args[0]) : 1001;
        String[] clients = { "CLI-101", "CLI-102", "CLI-103" };
        double[] montants = { 250.0, 99.9, 7400.0, 1200.0, 560.0, 12000.0, 45.5, 3100.0, 820.0, 5000.0 };

        Properties props = new Properties();
        // TODO TP2-1 : Configurer le producteur : adresse du cluster (Lab.BOOTSTRAP), clé en String (StringSerializer), valeur en JSON (JsonSerializer), acks=all

        try (KafkaProducer<String, Commande> producer = new KafkaProducer<>(props)) {
            for (int i = 0; i < montants.length; i++) {
                Commande c = new Commande("CMD-" + (premiere + i), clients[i % clients.length], montants[i], "CREEE");
                // TODO TP2-2 : Envoyer la commande dans TOPIC avec le client pour clé ; dans la callback, afficher la partition et l'offset (ou l'erreur)
            }
        } // close() : envoie les derniers messages et attend les réponses
    }
}
