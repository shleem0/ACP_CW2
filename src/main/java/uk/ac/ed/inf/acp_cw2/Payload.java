package uk.ac.ed.inf.acp_cw2;

public record Payload(
        int Id,
        String Payload
) {
    public Payload(int Id, String Payload){
        this.Id = Id;
        this.Payload = Payload;
    }
}
