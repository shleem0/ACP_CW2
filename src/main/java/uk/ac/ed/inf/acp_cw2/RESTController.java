package uk.ac.ed.inf.acp_cw2;

import com.rabbitmq.client.*;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import redis.clients.jedis.RedisClient;
import tools.jackson.databind.ObjectMapper;

import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.util.*;

@RestController
@RequestMapping("/api/v1/acp")
public class RESTController {

    ObjectMapper mapper = new ObjectMapper();

    @Value("${REDIS_HOST}")
    private String REDIS_HOST;

    @Value("${REDIS_PORT}")
    private String REDIS_PORT;

    @Value("${RABBITMQ_HOST}")
    private String RABBITMQ_HOST;

    @Value("${RABBITMQ_PORT}")
    private int RABBITMQ_PORT;

    @Value("${KAFKA_BOOTSTRAP_SERVERS}")
    private String KAFKA_BOOTSTRAP_SERVERS;


    @PutMapping("messages/rabbitmq/{queueName}/{messageCount}")
    public ResponseEntity<String> writeMessagesRabbit(@PathVariable String queueName, @PathVariable int messageCount) {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(RABBITMQ_HOST);
        factory.setPort(RABBITMQ_PORT);

        Connection connection;
        Channel channel;

        if (messageCount <= 0){
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("Invalid message count");
        }

        if (queueName.isEmpty()){
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("Queue name cannot be empty");
        }

        try {
            connection = factory.newConnection();
            channel = connection.createChannel();
        } catch (Exception e) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND).body("RabbitMQ connection failed");
        }

        try {
            for (int i = 0; i < messageCount; i++) {

                BasicMessage message = new BasicMessage(SystemConstants.SID, i);
                String messageStr = mapper.writeValueAsString(message);
                channel.basicPublish("", queueName, null, messageStr.getBytes());
            }
        }
        catch (Exception e) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("Message failed to send");
        }

        try {
            channel.close();
            connection.close();
        }
        catch (Exception e) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("Could not close connection");
        }

        return ResponseEntity.ok().build();
    }


    @PutMapping("messages/kafka/{writeTopic}/{messageCount}")
    public ResponseEntity<String> writeMessagesKafka(@PathVariable String writeTopic, @PathVariable int messageCount){
        Producer<String, String> producer;

        if (messageCount <= 0){
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("Invalid message count");
        }

        if (writeTopic.isEmpty()){
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("Topic name cannot be empty");
        }

        try {
            Properties props = new Properties();
            props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA_BOOTSTRAP_SERVERS);
            props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

            producer = new KafkaProducer<>(props);
        }
        catch (Exception e) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("Kafka connection failed");
        }

        try{
            for (int i = 0; i < messageCount; i++) {

                BasicMessage message = new BasicMessage(SystemConstants.SID, i);
                String messageStr = mapper.writeValueAsString(message);

                ProducerRecord<String, String> record = new ProducerRecord<>(writeTopic, messageStr);
                producer.send(record);
            }
        }
        catch (Exception e) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("Message failed to send");
        }

        try{
            producer.flush();
            producer.close();
        }
        catch (Exception e) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("Could not close connection");
        }

        return ResponseEntity.ok().build();
    }


    @GetMapping("messages/rabbitmq/{queueName}/{timeoutInMsec}")
    public ResponseEntity<List<String>> readMessagesRabbit(@PathVariable String queueName, @PathVariable int timeoutInMsec){
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(RABBITMQ_HOST);
        factory.setPort(RABBITMQ_PORT);

        Connection connection;
        Channel channel;

        if (timeoutInMsec < 0){
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(Collections.singletonList("Invalid timeout"));
        }

        if (queueName.isEmpty()){
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(Collections.singletonList("Queue name cannot be empty"));
        }

        try {
            connection = factory.newConnection();
            channel = connection.createChannel();
        } catch (Exception e) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND).body(Collections.singletonList("RabbitMQ connection failed"));
        }

        List<String> messages = new ArrayList<>();
        long endTime = (long) (System.currentTimeMillis() + timeoutInMsec * 0.8);

        try {
            while (System.currentTimeMillis() < endTime) {

                GetResponse response = channel.basicGet(queueName, true);

                if (response != null) {
                    String content = new String(response.getBody());
                    messages.add(content);
                }
            }
        }
        catch (Exception e) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(Collections.singletonList("Failed to fetch messages"));
        }

        return ResponseEntity.ok().body(messages);
    }

    @GetMapping("messages/kafka/{readTopic}/{timeoutInMsec}")
    public ResponseEntity<List<String>> readMessagesKafka(@PathVariable String readTopic, @PathVariable int timeoutInMsec){
        if (timeoutInMsec < 0){
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(Collections.singletonList("Invalid message count"));
        }

        if (readTopic.isEmpty()){
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(Collections.singletonList("Topic name cannot be empty"));
        }

        KafkaConsumer<String, String> consumer;

        try {
            Properties props = new Properties();
            props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA_BOOTSTRAP_SERVERS);
            props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

            consumer = new KafkaConsumer<>(props);
        }
        catch (Exception e) {
            System.out.println(e.getMessage());
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(Collections.singletonList("Kafka connection failed"));
        }

        ArrayList<String> messages = new ArrayList<>();
        long endTime = (long) (System.currentTimeMillis() + timeoutInMsec * 0.9);

        try {
            List<PartitionInfo> partitions = consumer.partitionsFor(readTopic);

            List<TopicPartition> topicPartitions = partitions.stream()
                    .map(p -> new TopicPartition(readTopic, p.partition()))
                    .toList();

            consumer.assign(topicPartitions);
            consumer.seekToBeginning(topicPartitions);

            while (System.currentTimeMillis() < endTime) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis((100)));

                for (ConsumerRecord<String, String> record : records) {
                    if (record.value() != null) {
                        messages.add(record.value());
                    }
                }
            }
        }
        catch (Exception e) {
            System.out.println(e.getMessage());
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(Collections.singletonList("Failed to fetch messages"));
        }

        return ResponseEntity.ok().body(messages);
    }

    @GetMapping("messages/sorted/rabbitmq/{queueName}/{messagesToConsider}")
    public ResponseEntity readMessagesSortedRabbit(@PathVariable String queueName, @PathVariable int messagesToConsider){
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(RABBITMQ_HOST);
        factory.setPort(RABBITMQ_PORT);

        Connection connection;
        Channel channel;

        if (messagesToConsider < 0){
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(Collections.singletonList("Invalid number of messages"));
        }

        if (queueName.isEmpty()){
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(Collections.singletonList("Queue name cannot be empty"));
        }

        try {
            connection = factory.newConnection();
            channel = connection.createChannel();
        } catch (Exception e) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND).body(Collections.singletonList("RabbitMQ connection failed"));
        }

        List<Payload> payloads = new ArrayList<>();
        int messagesRead = 0;

        try {
            while (messagesRead < messagesToConsider) {
                GetResponse response = channel.basicGet(queueName, true);

                if (response != null) {
                    String content = new String(response.getBody());
                    Payload payload = mapper.readValue(content, Payload.class);
                    payloads.add(payload);
                    messagesRead++;
                }
            }
        }
        catch (Exception e) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(Collections.singletonList("Failed to read messages"));
        }

        payloads.sort(Comparator.comparingInt(Payload::Id));
        return ResponseEntity.ok().body(payloads);
    }

    @GetMapping("/messages/sorted/kafka/{topic}/{messagesToConsider}")
    public ResponseEntity readMessagesSortedKafka(@PathVariable String topic, @PathVariable int messagesToConsider){
        if (messagesToConsider < 0){
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(Collections.singletonList("Invalid message count"));
        }

        if (topic.isEmpty()){
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(Collections.singletonList("Topic name cannot be empty"));
        }

        KafkaConsumer<String, String> consumer;

        try {
            Properties props = new Properties();
            props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA_BOOTSTRAP_SERVERS);
            props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

            consumer = new KafkaConsumer<>(props);
        }
        catch (Exception e) {
            System.out.println(e.getMessage());
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(Collections.singletonList("Kafka connection failed"));
        }

        ArrayList<Payload> payloads = new ArrayList<>();
        int messagesRead = 0;

        try {
            List<PartitionInfo> partitions = consumer.partitionsFor(topic);

            List<TopicPartition> topicPartitions = partitions.stream()
                    .map(p -> new TopicPartition(topic, p.partition()))
                    .toList();

            consumer.assign(topicPartitions);
            consumer.seekToBeginning(topicPartitions);

            while (messagesRead < messagesToConsider){
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis((100)));

                for (ConsumerRecord<String, String> record : records) {
                    if (record.value() != null) {
                        Payload payload = mapper.readValue(record.value(), Payload.class);
                        payloads.add(payload);
                        messagesRead++;
                    }

                    if (messagesRead >= messagesToConsider){
                        break;
                    }
                }
            }
        }
        catch (Exception e) {
            System.out.println(e.getMessage());
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(Collections.singletonList("Failed to fetch messages"));
        }

        payloads.sort(Comparator.comparingInt(Payload::Id));
        return ResponseEntity.ok().body(payloads);
    }


    @PostMapping("splitter")
    public ResponseEntity splitter(@RequestBody String splitterInfo){

        SplitterInfo info = mapper.readValue(splitterInfo, SplitterInfo.class);

        if (info.messageCount() > 500){
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(Collections.singletonList("Message count exceeds 500"));
        }

        RedisClient redisClient;

        try {
            redisClient = RedisClient.create("redis://" + REDIS_HOST + ":" + REDIS_PORT);
        }
        catch (Exception e) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("Could not connect to redis");
        }

        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(RABBITMQ_HOST);
        factory.setPort(RABBITMQ_PORT);

        Connection connection;
        Channel channel;

        try {
            connection = factory.newConnection();
            channel = connection.createChannel();
        } catch (Exception e) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND).body(Collections.singletonList("RabbitMQ connection failed"));
        }

        List<SplitterMessage> messages = new ArrayList<>();
        int messagesRead = 0;

        try {
            while (messagesRead < info.messageCount()) {
                GetResponse response = channel.basicGet(info.readQueue(), true);

                if (response != null) {
                    String content = new String(response.getBody());
                    SplitterMessage message = mapper.readValue(content, SplitterMessage.class);
                    messages.add(message);
                    messagesRead++;
                }
            }
        }
        catch (Exception e) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(Collections.singletonList("Failed to read messages"));
        }

        float evenAvg;
        float oddAvg;
        int evenCount;
        int oddCount;

        try {
            if (!redisClient.exists("average_even")) {
                evenAvg = 0f;
                redisClient.set("average_even", "0.0");
            } else {
                evenAvg = Float.parseFloat(redisClient.get("average_even"));
            }

            if (!redisClient.exists("average_odd")) {
                oddAvg = 0f;
                redisClient.set("average_odd", "0.0");
            } else {
                oddAvg = Float.parseFloat(redisClient.get("average_odd"));
            }


            if (!redisClient.exists("count_even")) {
                evenCount = 0;
                redisClient.set("count_even", "0");
            } else {
                evenCount = Integer.parseInt(redisClient.get("count_even"));
            }


            if (!redisClient.exists("count_odd")) {
                oddCount = 0;
                redisClient.set("count_odd", "0");
            } else {
                oddCount = Integer.parseInt(redisClient.get("count_odd"));
            }
        }
        catch (Exception e) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("Could not fetch/set redis counter values");
        }


        for (SplitterMessage message : messages){

            if (message.Id() % 2 == 0){
                Map<String, String> even = new HashMap<>();
                even.put(Integer.toString(message.Id()), mapper.writeValueAsString(message));
                redisClient.hset(info.redisHashEven(), even);

                evenAvg = ((evenAvg * evenCount) + message.Value()) / (evenCount + 1);
                redisClient.set("average_even", String.format("%.2f", evenAvg));

                evenCount++;
                redisClient.set("count_even", String.valueOf(evenCount));
            }

            else{
                Map<String, String> odd = new HashMap<>();
                odd.put(Integer.toString(message.Id()), mapper.writeValueAsString(message));
                redisClient.hset(info.redisHashOdd(), odd);

                oddAvg = ((oddAvg * oddCount) + message.Value()) / (oddCount + 1);
                redisClient.set("average_odd", String.format("%.2f", oddAvg));

                oddCount++;
                redisClient.set("count_odd", String.valueOf(oddCount));
            }
        }

        return ResponseEntity.ok().build();
    }


    @PostMapping("/transformMessages")
    public ResponseEntity transformMessages(@RequestBody String transformMessagesInfo){

        TransformInfo info = mapper.readValue(transformMessagesInfo, TransformInfo.class);

        RedisClient redisClient;

        try {
            redisClient = RedisClient.create("redis://" + REDIS_HOST + ":" + REDIS_PORT);
        }
        catch (Exception e) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("Could not connect to redis");
        }

        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(RABBITMQ_HOST);
        factory.setPort(RABBITMQ_PORT);

        Connection connection;
        Channel channel;

        try {
            connection = factory.newConnection();
            channel = connection.createChannel();
        } catch (Exception e) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND).body(Collections.singletonList("RabbitMQ connection failed"));
        }

        int messagesRead = 0;

        int totalMessagesWritten = 0;
        int totalMessagesProcessed = 0;
        int totalRedisUpdates = 0;
        float totalValueWritten = 0f;
        float totalAdded = 0f;

        try {
            while (messagesRead < info.messageCount()) {
                GetResponse response = channel.basicGet(info.readQueue(), true);

                if (response != null) {
                    messagesRead++;
                    String content = new String(response.getBody());
                    System.out.println(content);
                    TombstoneMessage tsMessage = null;
                    TransformMessage message = null;

                    try {
                        message = mapper.readValue(content, TransformMessage.class);
                    } catch (Exception e) {
                        tsMessage = mapper.readValue(content, TombstoneMessage.class);
                    }

                    if (tsMessage == null) {

                        if (!redisClient.exists(message.key()) || Integer.parseInt(redisClient.get(message.key())) < message.version()) {

                            message = new TransformMessage(message.key(), message.version(), (float) (message.value() + 10.5));
                            totalAdded += 10.5;
                            totalMessagesProcessed++;
                            redisClient.set(message.key(), String.valueOf(message.version()));
                            totalRedisUpdates++;
                            System.out.println("Not present/new version - added to Redis\n");
                        }

                        String messageStr = mapper.writeValueAsString(message);
                        channel.basicPublish("", info.writeQueue(), null, messageStr.getBytes());
                        totalMessagesWritten++;
                        totalValueWritten += message.value();

                    } else {

                        redisClient.flushAll();
                        totalMessagesWritten++;
                        totalRedisUpdates++;
                        TombstoneInfo tsInfo = new TombstoneInfo(totalMessagesWritten, totalMessagesProcessed,
                                totalRedisUpdates, totalValueWritten, totalAdded);

                        String tsStr = mapper.writeValueAsString(tsInfo);
                        channel.basicPublish("", info.writeQueue(), null, tsStr.getBytes());
                    }
                }
            }
        }
        catch (Exception e) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(Collections.singletonList("Failed to read messages"));
        }

        return ResponseEntity.ok().build();
    }


    //---HELPER FUNCTIONS---
    @PutMapping("messages/rabbitmq/payloads/{queueName}/{messageCount}")
    public ResponseEntity<String> writePayloadsRabbit(@PathVariable String queueName, @PathVariable int messageCount) {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(RABBITMQ_HOST);
        factory.setPort(RABBITMQ_PORT);

        Connection connection;
        Channel channel;

        if (messageCount <= 0){
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("Invalid message count");
        }

        if (queueName.isEmpty()){
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("Queue name cannot be empty");
        }

        try {
            connection = factory.newConnection();
            channel = connection.createChannel();
        } catch (Exception e) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND).body("RabbitMQ connection failed");
        }

        try {
            for (int i = 0; i < messageCount; i++) {

                Random r = new Random();
                int id = r.nextInt(0, 1000);
                Payload payload = new Payload(id, ("message " + i));
                String payloadStr = mapper.writeValueAsString(payload);
                channel.basicPublish("", queueName, null, payloadStr.getBytes());
            }
        }
        catch (Exception e) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("Message failed to send");
        }

        try {
            channel.close();
            connection.close();
        }
        catch (Exception e) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("Could not close connection");
        }

        return ResponseEntity.ok().build();
    }

    @PutMapping("messages/kafka/payloads/{writeTopic}/{messageCount}")
    public ResponseEntity<String> writePayloadsKafka(@PathVariable String writeTopic, @PathVariable int messageCount){
        Producer<String, String> producer;

        if (messageCount <= 0){
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("Invalid message count");
        }

        if (writeTopic.isEmpty()){
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("Topic name cannot be empty");
        }

        try {
            Properties props = new Properties();
            props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA_BOOTSTRAP_SERVERS);
            props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

            producer = new KafkaProducer<>(props);
        }
        catch (Exception e) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("Kafka connection failed");
        }

        try{
            for (int i = 0; i < messageCount; i++) {

                Random r = new Random();
                int id = r.nextInt(0, 1000);
                Payload payload = new Payload(id, ("message " + i));
                String payloadStr = mapper.writeValueAsString(payload);

                ProducerRecord<String, String> record = new ProducerRecord<>(writeTopic, payloadStr);
                producer.send(record);
            }
        }
        catch (Exception e) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("Message failed to send");
        }

        try{
            producer.flush();
            producer.close();
        }
        catch (Exception e) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("Could not close connection");
        }

        return ResponseEntity.ok().build();
    }

    @PutMapping("messages/rabbitmq/splitter/{queueName}/{messageCount}")
    public ResponseEntity<String> writeSplitterRabbit(@PathVariable String queueName, @PathVariable int messageCount) {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(RABBITMQ_HOST);
        factory.setPort(RABBITMQ_PORT);

        Connection connection;
        Channel channel;

        if (messageCount <= 0){
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("Invalid message count");
        }

        if (queueName.isEmpty()){
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("Queue name cannot be empty");
        }

        try {
            connection = factory.newConnection();
            channel = connection.createChannel();
        } catch (Exception e) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND).body("RabbitMQ connection failed");
        }

        try {
            for (int i = 0; i < messageCount; i++) {

                Random r = new Random();
                int value = r.nextInt(0, 1000);
                SplitterMessage message = new SplitterMessage(i, value, "idk");
                String messageStr = mapper.writeValueAsString(message);
                channel.basicPublish("", queueName, null, messageStr.getBytes());
            }
        }
        catch (Exception e) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("Message failed to send");
        }

        try {
            channel.close();
            connection.close();
        }
        catch (Exception e) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("Could not close connection");
        }

        return ResponseEntity.ok().build();
    }

    @PutMapping("messages/rabbitmq/transformMessages/{queueName}/{messageCount}")
    public ResponseEntity<String> writeTransformRabbit(@PathVariable String queueName, @PathVariable int messageCount) {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(RABBITMQ_HOST);
        factory.setPort(RABBITMQ_PORT);

        Connection connection;
        Channel channel;

        if (messageCount <= 0){
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("Invalid message count");
        }

        if (queueName.isEmpty()){
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("Queue name cannot be empty");
        }

        try {
            connection = factory.newConnection();
            channel = connection.createChannel();
        } catch (Exception e) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND).body("RabbitMQ connection failed");
        }

        try {
            for (int i = 0; i < messageCount; i++) {

                Random r = new Random();
                int version = r.nextInt(0, 100);
                Object message;
                if (version < 80) {
                    message = new TransformMessage(Integer.toString(i % 3), version, i);
                }
                else{
                    message = new TombstoneMessage("TOMBSTONE");
                }
                String messageStr = mapper.writeValueAsString(message);
                channel.basicPublish("", queueName, null, messageStr.getBytes());
            }
        }
        catch (Exception e) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("Message failed to send");
        }

        try {
            channel.close();
            connection.close();
        }
        catch (Exception e) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("Could not close connection");
        }

        return ResponseEntity.ok().build();
    }
}





