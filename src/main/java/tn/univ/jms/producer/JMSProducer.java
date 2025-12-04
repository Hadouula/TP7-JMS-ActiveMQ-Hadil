package tn.univ.jms.producer;

import javax.jms.*;
import org.apache.activemq.ActiveMQConnectionFactory;

public class JMSProducer {
    public static void main(String[] args) {
        String brokerUrl = "tcp://localhost:61616";
        String topicName = "TP7.TOPIC";
        String senderName = "Hadil"; // Remplacez par votre nom
        
        Connection connection = null;
        Session session = null;
        MessageProducer producer = null;
        
        try {
            // 1. Création de la ConnectionFactory
            ConnectionFactory factory = new ActiveMQConnectionFactory(brokerUrl);
            
            // 2. Création de la connexion
            connection = factory.createConnection();
            connection.start();
            
            // 3. Création de la session (transactionnelle)
            session = connection.createSession(true, Session.AUTO_ACKNOWLEDGE);
            
            // 4. Création du Topic
            Destination destination = session.createTopic(topicName);
            
            // 5. Création du MessageProducer
            producer = session.createProducer(destination);
            producer.setDeliveryMode(DeliveryMode.NON_PERSISTENT); // Message non persistant
            
            // 6. Création et envoi du message
            String messageText = "Hello World! From: " + senderName;
            TextMessage message = session.createTextMessage(messageText);
            
            System.out.println("Envoi du message...");
            producer.send(message);
            
            // 7. Commit de la transaction
            session.commit();
            
            System.out.println("==========================================");
            System.out.println("Message envoyé avec succès !");
            System.out.println("Destination : " + topicName);
            System.out.println("Contenu : " + messageText);
            System.out.println("==========================================");
            
        } catch (JMSException e) {
            System.err.println("Erreur JMS :");
            e.printStackTrace();
            try {
                if (session != null) {
                    session.rollback(); // Rollback en cas d'erreur
                }
            } catch (JMSException ex) {
                ex.printStackTrace();
            }
        } finally {
            // 8. Fermeture des ressources
            try {
                if (producer != null) producer.close();
                if (session != null) session.close();
                if (connection != null) connection.close();
            } catch (JMSException e) {
                e.printStackTrace();
            }
        }
    }
}