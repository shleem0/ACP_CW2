package uk.ac.ed.inf.acp_cw2;

public record TombstoneMessage(String key){

    public TombstoneMessage(String key){
        this.key = key;
    }
}
