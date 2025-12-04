package tn.univ.jms.consumer;

import javax.jms.*;
import org.apache.activemq.ActiveMQConnectionFactory;

public class JMSConsumer {
    public static void main(String[] args) {
        String brokerUrl = "tcp://localhost:61616";
        String topicName = "TP7.TOPIC";
        
        Connection connection = null;
        Session session = null;
        MessageConsumer consumer = null;
        
        try {
            // 1. Création de la ConnectionFactory
            ConnectionFactory factory = new ActiveMQConnectionFactory(brokerUrl);
            
            // 2. Création de la connexion
            connection = factory.createConnection();
            connection.setClientID("TP7-Consumer"); // ID client unique
            connection.start();
            
            // 3. Création de la session (non transactionnelle pour le listener)
            session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            
            // 4. Création du Topic
            Destination destination = session.createTopic(topicName);
            
            // 5. Création du MessageConsumer
            consumer = session.createConsumer(destination);
            
            // 6. Configuration du MessageListener (réception asynchrone)
            consumer.setMessageListener(new MessageListener() {
                @Override
                public void onMessage(Message message) {
                    try {
                        if (message instanceof TextMessage) {
                            TextMessage textMessage = (TextMessage) message;
                            String text = textMessage.getText();
                            
                            System.out.println("\n==========================================");
                            System.out.println("NOUVEAU MESSAGE REÇU !");
                            System.out.println("Date/Heure : " + new java.util.Date());
                            System.out.println("Contenu : " + text);
                            System.out.println("JMS Message ID : " + message.getJMSMessageID());
                            System.out.println("==========================================");
                        } else {
                            System.out.println("Message reçu (non texte) : " + message);
                        }
                    } catch (JMSException e) {
                        System.err.println("Erreur lors du traitement du message :");
                        e.printStackTrace();
                    }
                }
            });
            
            System.out.println("==========================================");
            System.out.println("Consumer JMS démarré avec succès !");
            System.out.println("En attente de messages sur : " + topicName);
            System.out.println("Broker : " + brokerUrl);
            System.out.println("==========================================");
            System.out.println("\nAppuyez sur ENTRÉE pour arrêter le consumer...");
            
            // Garder l'application en vie
            System.in.read();
            
        } catch (Exception e) {
            System.err.println("Erreur dans le consumer :");
            e.printStackTrace();
        } finally {
            // 7. Fermeture des ressources
            try {
                if (consumer != null) consumer.close();
                if (session != null) session.close();
                if (connection != null) connection.close();
                
                System.out.println("\nConsumer arrêté.");
            } catch (JMSException e) {
                e.printStackTrace();
            }
        }
    }
}
