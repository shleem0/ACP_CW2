package uk.ac.ed.inf.acp_cw2;

public record TransformMessage(String key, int version, float value){

    public TransformMessage(String key, int version, float value){
        this.key = key;
        this.version = version;
        this.value = value;
    }
}
