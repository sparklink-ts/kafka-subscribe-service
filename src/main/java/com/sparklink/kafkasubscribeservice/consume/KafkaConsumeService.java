package com.sparklink.kafkasubscribeservice.consume;

import java.time.Duration;
import java.util.Arrays;
import java.util.Properties;

import com.sparklink.kafkasubscribeservice.configuration.KafkaSubscribeConfiguration;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;


public class KafkaConsumeService {

	Logger logger= LoggerFactory.getLogger(KafkaConsumeService.class.getName());
	
	@Autowired
	private KafkaSubscribeConfiguration kafkaConfiguration;
    private String bootstrapServers;

    public String updatedMessage;
    public String updatedKeyFlag = "";
	
	public void consumeMessage(String strGroupID, String strTopic){

        logger.info("\n\n consumeMessage...");

        //bootstrapServers= kafkaConfiguration.getIpaddress() + ":" + kafkaConfiguration.getPort(); //"127.0.0.1:9092";
        bootstrapServers = "127.0.0.1:9092"; //"192.168.1.5:9092";
        String grp_id = strGroupID; //"kafka-message-app";
        String topic = strTopic; //"kafka-hello-message";
        
        logger.info("\n bootstrapServers :: " + bootstrapServers + "\n strGroupID :: " + strGroupID + "\n strTopic :: " + strTopic);
        
        //Creating consumer properties
        Properties consumerProperties=new Properties();
        consumerProperties.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,bootstrapServers);
        consumerProperties.setProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,StringDeserializer.class.getName());
        consumerProperties.setProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,StringDeserializer.class.getName());
        consumerProperties.setProperty(ConsumerConfig.GROUP_ID_CONFIG,grp_id);
        consumerProperties.setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,"earliest");
        
        //creating consumer
        KafkaConsumer kafkaConsumer = new KafkaConsumer(consumerProperties);
        
        //Subscribing
        kafkaConsumer.subscribe(Arrays.asList(topic));
        if(kafkaConsumer !=null)
            updatedKeyFlag = "id_0";
        //polling
        while(true){
            ConsumerRecords<String,String> consumerRecords = kafkaConsumer.poll(Duration.ofMillis(100));
            for(ConsumerRecord<String,String> record: consumerRecords){
                //logger.info("\n\n Key: "+ record.key() + ", Message:" +record.value() + "Partition:" + record.partition()+",Offset:"+record.offset());

            	logger.info("\n\nSuccessfully consumed the details as: \n" +
                        "Key:" + record.key() + "\n" +
                        "Topic:" + record.topic() + "\n" +
                        "Message:" + record.value() + "\n" +
                        "Partition:" + record.partition() + "\n" +
                        "Offset" + record.offset() + "\n" +
                        "Timestamp" + record.timestamp() + "\n\n");

                logger.info("\n\n updatedKeyFlag :" + updatedKeyFlag + " Key:" + record.key());
            	if(updatedKeyFlag != record.key()) {
                    updatedKeyFlag = record.key();
                    updatedMessage = updatedMessage + record.value() + "\n";
                    setUpdatedMessage(updatedMessage);
                }
            }

            //kafkaConsumer.close();
        }
        
    }

    public String getUpdatedMessage() {
        return updatedMessage;
    }

    public void setUpdatedMessage(String updatedMessage) {
        this.updatedMessage = updatedMessage;
    }
}
