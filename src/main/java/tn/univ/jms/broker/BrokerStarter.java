package tn.univ.jms.broker;

import org.apache.activemq.broker.BrokerService;

public class BrokerStarter {
    public static void main(String[] args) {
        BrokerService broker = new BrokerService();
        try {
            // Configuration du broker
            broker.setBrokerName("TP7-Broker");
            broker.setPersistent(false); // Mode non persistant pour le TP
            broker.addConnector("tcp://0.0.0.0:61616"); // Écoute sur le port 61616
            
            // Démarrer le broker
            broker.start();
            
            System.out.println("==========================================");
            System.out.println("Broker ActiveMQ démarré avec succès !");
            System.out.println("URL : tcp://localhost:61616");
            System.out.println("Broker Name : TP7-Broker");
            System.out.println("==========================================");
            System.out.println("\nAppuyez sur CTRL+C pour arrêter le broker...");
            
            // Garder l'application en vie
            Thread.sleep(Long.MAX_VALUE);
            
        } catch (Exception e) {
            System.err.println("Erreur lors du démarrage du broker :");
            e.printStackTrace();
        }
    }
}