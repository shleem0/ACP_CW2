package uk.ac.ed.inf.acp_cw2;

public record SplitterInfo(String readQueue, String writeTopicOdd, String redisHashOdd, String writeTopicEven,
                           String redisHashEven, int messageCount){

    public SplitterInfo(String readQueue, String writeTopicOdd, String redisHashOdd, String writeTopicEven,
                        String redisHashEven, int messageCount){
        this.readQueue = readQueue;
        this.writeTopicOdd = writeTopicOdd;
        this.redisHashOdd = redisHashOdd;
        this.writeTopicEven = writeTopicEven;
        this.redisHashEven = redisHashEven;
        this.messageCount = messageCount;
    }
}
