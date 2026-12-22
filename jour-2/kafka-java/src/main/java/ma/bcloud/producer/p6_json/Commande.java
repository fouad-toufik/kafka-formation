package ma.bcloud.producer.p6_json;

/**
 * L'événement métier envoyé dans Kafka (démos P6 et C4).
 * Un record Java est une classe de données immuable : Jackson sait la convertir en JSON et inversement.
 */
public record Commande(String id, String client, double montant, String statut) {
}
