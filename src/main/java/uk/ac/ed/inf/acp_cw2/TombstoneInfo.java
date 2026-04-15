package uk.ac.ed.inf.acp_cw2;

public record TombstoneInfo(int totalMessagesWritten, int totalMessagesProcessed, int totalRedisUpdates,
                            float totalValueWritten, float totalAdded){

    public TombstoneInfo(int totalMessagesWritten, int totalMessagesProcessed, int totalRedisUpdates,
                         float totalValueWritten, float totalAdded){
        this.totalMessagesWritten = totalMessagesWritten;
        this.totalMessagesProcessed = totalMessagesProcessed;
        this.totalRedisUpdates = totalRedisUpdates;
        this.totalValueWritten = totalValueWritten;
        this.totalAdded = totalAdded;
    }
}
