package com.sparklink.kafkasubscribeservice.configuration;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;
import org.springframework.stereotype.Component;

@Component
@Configuration
public class KafkaSubscribeConfiguration {

	@Value("${bootstrapServers.kafka.ipaddress}")
	private String ipaddress;
	
	@Value("${bootstrapServers.kafka.port}")
	private String port;

	public String getIpaddress() {
		return ipaddress;
	}

	public void setIpaddress(String ipaddress) {
		this.ipaddress = ipaddress;
	}

	public String getPort() {
		return port;
	}

	public void setPort(String port) {
		this.port = port;
	}

}
