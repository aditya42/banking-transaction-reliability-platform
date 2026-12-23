package bank;

import org.junit.jupiter.api.Test;
import static io.restassured.RestAssured.given;
import static org.hamcrest.Matchers.*;

class ReplayTest {
    @Test void retryAfterLostAcknowledgement() {
        String body = "{\"sender\":\"A101\",\"recipient\":\"A102\",\"amount\":250}";
        int id = given().contentType("application/json").header("Idempotency-Key", "java-replay")
            .body(body).post("http://127.0.0.1:8080/api/transfers")
            .then().statusCode(201).extract().path("id");
        // WireMock models an unavailable client gateway during retry.
        given().contentType("application/json").header("Idempotency-Key", "java-replay")
            .body(body).post("http://127.0.0.1:8089/api/transfers").then().statusCode(503);
        given().contentType("application/json").header("Idempotency-Key", "java-replay")
            .body(body).post("http://127.0.0.1:8080/api/transfers")
            .then().statusCode(200).body("id", equalTo(id), "amount", equalTo(250));
        given().get("http://127.0.0.1:8080/api/state").then()
            .statusCode(200).body("count", equalTo(4), "reconciled", equalTo(true));
    }
}
