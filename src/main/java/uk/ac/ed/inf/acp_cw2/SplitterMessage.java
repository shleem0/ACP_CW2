package uk.ac.ed.inf.acp_cw2;

public record SplitterMessage(int Id, float Value, String AdditionalData){

    public SplitterMessage(int Id, float Value, String AdditionalData){
        this.Id = Id;
        this.Value = Value;
        this.AdditionalData = AdditionalData;
    }
}
