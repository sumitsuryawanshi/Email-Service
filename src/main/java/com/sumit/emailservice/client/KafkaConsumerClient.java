package com.sumit.emailservice.client;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sumit.emailservice.dtos.EmailDto;
import com.sumit.emailservice.utils.EmailUtil;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import javax.mail.Authenticator;
import javax.mail.PasswordAuthentication;
import javax.mail.Session;
import java.util.Properties;

@Component
public class KafkaConsumerClient {

    @Autowired
    private ObjectMapper objectMapper;

    @Value("${email.smtp.host}")
    private String smtpHost;

    @Value("${email.smtp.port}")
    private String smtpPort;

    @Value("${email.smtp.auth}")
    private String smtpAuth;

    @Value("${email.smtp.starttls.enable}")
    private String smtpStartTls;

    @Value("${email.username}")
    private String emailUsername;

    @Value("${email.password}")
    private String emailPassword;

    @KafkaListener(topics = "email-topic", groupId = "email-service-group")
    public void sendMessage(String message) {
        try {
            System.out.println("Received Message: " + message);

            // Parse the message to EmailDto
            EmailDto emailDto = objectMapper.readValue(message, EmailDto.class);

            System.out.println("Sending email to: " + emailDto.getTo());
            System.out.println("Subject: " + emailDto.getSubject());

            // Setup email properties
            Properties props = new Properties();
            props.put("mail.smtp.host", smtpHost);
            props.put("mail.smtp.port", smtpPort);
            props.put("mail.smtp.auth", smtpAuth);
            props.put("mail.smtp.starttls.enable", smtpStartTls);
            props.put("mail.smtp.ssl.trust", smtpHost);

            // Create authenticator
            Authenticator auth = new Authenticator() {
                protected PasswordAuthentication getPasswordAuthentication() {
                    return new PasswordAuthentication(emailUsername, emailPassword);
                }
            };
            
            Session session = Session.getInstance(props, auth);
            EmailUtil.sendEmail(session, emailDto.getTo(), emailDto.getSubject(), emailDto.getBody());
        } catch (Exception e) {
            System.err.println("Error processing Kafka message: " + e.getMessage());
            e.printStackTrace();
        }
    }
}