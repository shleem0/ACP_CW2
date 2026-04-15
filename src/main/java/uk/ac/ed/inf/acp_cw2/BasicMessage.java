package uk.ac.ed.inf.acp_cw2;

public record BasicMessage(
        String uid,
        int counter
) {
    public BasicMessage(String uid, int counter) {
        this.uid = uid;
        this.counter = counter;
    }

}
