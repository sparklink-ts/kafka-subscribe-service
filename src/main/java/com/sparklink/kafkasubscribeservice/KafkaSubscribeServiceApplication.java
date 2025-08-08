package com.sparklink.kafkasubscribeservice;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
//import org.springframework.cloud.client.discovery.EnableDiscoveryClient;

@SpringBootApplication
//@EnableDiscoveryClient
public class KafkaSubscribeServiceApplication {

	public static void main(String[] args) {
		SpringApplication.run(KafkaSubscribeServiceApplication.class, args);
	}

}
