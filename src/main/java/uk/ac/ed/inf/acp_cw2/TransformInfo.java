package uk.ac.ed.inf.acp_cw2;

public record TransformInfo(String readQueue, String writeQueue, int messageCount) {

    public TransformInfo(String readQueue, String writeQueue, int messageCount) {
        this.readQueue = readQueue;
        this.writeQueue = writeQueue;
        this.messageCount = messageCount;
    }
}
