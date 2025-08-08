package com.sparklink.kafkasubscribeservice.controller;

import java.util.concurrent.ExecutionException;
import com.sparklink.kafkasubscribeservice.consume.KafkaConsumeService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;


@RestController
@RequestMapping(value="/rest-api-kafka-subscribe-service")
public class KafkaSubscribeServiceController {

	//private Logger logger=LoggerFactory.getLogger(this.getClass());
	//********Default call***********//

	KafkaConsumeService consumerService = new KafkaConsumeService();

	@GetMapping("/consumeMessage/{groupId}/{topic}")
	//return a bean back  
	public String consumeMessage(@PathVariable String groupId, @PathVariable String topic) throws ExecutionException, InterruptedException
	{  
		//String grp_id = "kafka-message-app";
		consumerService.consumeMessage(groupId, topic);

		return "Success";
	}

	@GetMapping("/getUpdatedMessage")
	public String getUpdatedMessage(){
		return consumerService.getUpdatedMessage();
	}
	
}
